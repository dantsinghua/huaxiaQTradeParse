"""实测投影与逐消息核对。不在正式解析器内拆消息，不把答案回填到我方结果。"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.es_sync_fuzzy import EsFuzzyService

from .dataset import KEYS, bare, code_market, filled, norm


def load(path):
    with Path(path).open(encoding='utf8') as lines:
        return [json.loads(line) for line in lines if line.strip()]


def price(row):
    chosen = {'净价': 'deal_net_price', '全价': 'deal_full_price'}.get(row.get('deal_price_form'), 'deal_yield_pct')
    return next(
        (row[k] for k in (chosen, 'deal_yield_pct', 'deal_net_price', 'deal_full_price') if filled(row.get(k))),
        None,
    )


def base_row(row, kind):
    return {
        'intent': kind,
        'code': code_market(row.get('bond_code')),
        'name': row.get('bond_name') or '',
        'risk': row.get('risk_flags_text') or '',
        'source': [],
    }


def convert(row, kind):
    z = base_row(row, kind)
    if kind == '行情':
        z.update(
            bid=row.get('bid_price'),
            bid_qty=row.get('bid_volume_wan'),
            ofr=row.get('ofr_price'),
            ofr_qty=row.get('ofr_volume_wan'),
            settle=row.get('settlement_raw') or '',
            quote_id=row.get('quote_id'),
            form=row.get('price_form'),
            description=row.get('parse_note'),
        )
        return z
    z.update(side=norm(row.get('our_direction')).lower(), counter=row.get('counterparty_name') or '')
    if kind == '成交':
        z.update(
            own_qty=row.get('deal_volume_wan'),
            price=price(row),
            settle=row.get('settlement_raw') or row.get('settlement_date') or '',
            form=row.get('deal_price_form'),
            state=row.get('deal_status'),
            event=row.get('deal_event'),
            deal_id=row.get('deal_id'),
        )
    else:
        z.update(
            own_price=row.get('our_price'),
            own_qty=row.get('our_volume_wan'),
            settle=row.get('settlement_date') or '',
            bid=row.get('counter_market_bid_price'),
            ofr=row.get('counter_market_ofr_price'),
            bid_qty=row.get('counter_market_bid_volume_wan'),
            ofr_qty=row.get('counter_market_ofr_volume_wan'),
            counter_price=row.get('counter_price'),
            counter_qty=row.get('counter_volume_wan'),
            state=row.get('inquiry_status'),
            inq_id=row.get('inquiry_id'),
            form=row.get('our_price_form'),
        )
    return z


def project(items, run_db, root=None):
    """用实际工作流返回的结果和状态构建原业务三表，保留所有无业务输出消息。"""
    repo = Path(__file__).resolve().parents[2] if root is None else Path(root)
    es = EsFuzzyService(sync_dir=repo / 'datasets/es_sync_samples', preserve_existing=True)
    if not es.status_snapshot().get('total_entities'):
        es.sync_from_directory(push_remote=False)
    with sqlite3.connect(f'file:{run_db}?mode=ro', uri=True) as con:
        if con.execute('select count(*)from ok').fetchone()[0] != len(items):
            raise ValueError('incomplete_run')
        result = {}
        sessions = defaultdict(list)
        for m in items:
            sessions[m['session']].append(m)
        for sid, parts in sessions.items():
            builder = SpotBusinessSheetBuilder(fuzzy_service=es)
            for seq, m in enumerate(parts):
                p = m['payload']
                rec = con.execute(
                    'select sid,seq,run,workflow,model,seconds,tokens,result,state,digest from ok where mid=?',
                    (m['mid'],),
                ).fetchone()
                if not rec or rec[:2] != (sid, seq):
                    raise ValueError('run_order')
                sig = hashlib.sha256(
                    json.dumps(p, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()
                ).hexdigest()
                if sig != rec[9]:
                    raise ValueError('message_changed')
                run, wf, model, dt, tokens = rec[2:7]
                r, s = json.loads(rec[7]), json.loads(rec[8])
                if r.get('message_id') != p['message_id']:
                    raise ValueError('run_identity')
                z = {
                    'status': r.get('processing_status'),
                    'records': [],
                    'run': run,
                    'workflow': wf,
                    'model': model,
                    'seconds': dt,
                    'tokens': tokens,
                    'tails': [
                        q.get('quote_id')
                        for q in r.get('quote_results') or []
                        if q.get('fields', {}).get('has_trailing_phrase')
                    ],
                }
                result[m['mid']] = z
                builder.add_message(
                    p,
                    r,
                    state=s,
                    session_key=sid,
                    session_seq=seq + 1,
                    session_pair=sid,
                    source_kind='批量语料解析原文' if m['tab'] == 3 else '现券语料跑批',
                )
            out = builder.finalize()
            for kind, key in [('行情', 'quote_rows'), ('询价', 'inquiry_rows'), ('成交', 'deal_rows')]:
                for rr in out[key]:
                    current = result[rr['message_id']]
                    record = convert(rr, kind)
                    if record.get('quote_id') in current['tails']:
                        record['tail'] = True
                    current['records'].append(record)
    return result


def bond_match(a, b):
    """代码和简称任选一个。缺后缀时按券码主体，双方都有市场时比较完整代码。"""
    x, y = bare(a.get('code')), bare(b.get('code'))
    u, v = bare(a.get('name')), bare(b.get('name'))
    return bool(
        (u and v and u == v)
        or (x and y and (x == y or (('.' not in x or '.' not in y) and x.partition('.')[0] == y.partition('.')[0])))
    )


def num(v):
    try:
        return Decimal(norm(v).replace(',', '').rstrip('%').removesuffix('元'))
    except InvalidOperation:
        return None


def equivalent(key, a, b):
    if key in ('code', 'name'):
        return bond_match(a, b)
    x, y = a.get(key), b.get(key)
    if not filled(x) or not filled(y):
        return False
    if key in KEYS[8:15]:
        p, q = num(x), num(y)
        if p is not None and q is not None:
            return p == q
    if key == 'settle':

        def settlement(t):
            raw = bare(t).replace('月', '.').replace('日', '')
            m = re.fullmatch(r'(?:(\d{4})[-/.])?(\d{1,2})[./-](\d{1,2})(.*)', raw)
            return (m[1], int(m[2]), int(m[3]), m[4]) if m else (None, raw)

        left, right = settlement(x), settlement(y)
        return left[1:] == right[1:] and (not left[0] or not right[0] or left[0] == right[0])
    return bare(x) == bare(y)


def eval_rows(m, main, parts):
    """生成核对候选。拆段候选仅可比对空缺项，不能挤走整句实测或新增业务行。"""
    actual = [dict(x) for x in main['records']]
    for position, x in enumerate(actual, 1):
        x['original_position'] = position
    if not parts:
        return actual
    first, tail = parts
    first_quotes = [q for q in first['records'] if q['intent'] == '行情']
    if len(first_quotes) != 1:
        return actual
    q = first_quotes[0]
    if (
        len(actual) < len(m['gold'])
        and any(x.get('tail') and bond_match(x, q) for x in actual)
        and not any(
            x['intent'] == '行情' and bond_match(q, x) and all(q.get(k) == x.get(k) for k in KEYS[10:14])
            for x in actual
        )
    ):
        actual.insert(0, dict(q, split='原行情段', exec=first['run']))
    for x in actual:
        if not bond_match(x, q):
            continue
        if x.get('tail'):
            x['prior'] = q
        if x['intent'] == '询价' and (filled(x.get('counter_price')) or filled(x.get('own_price'))):
            x['tail'] = True
            x['prior'] = q
    if len(m['gold']) > 1 and len(actual) < len(m['gold']):
        opts = [x for x in tail['records'] if bond_match(x, q) and x['intent'] in ('询价', '行情')]
        if len(opts) == 1 and not any(x.get('tail') for x in actual):
            actual.append(dict(opts[0], split='附带短句', tail=True, prior=q, exec=tail['run']))
    return actual


def visible_values(row):
    """报价后的口语议价另有同侧价格和量，仅核对时可视作该侧一组完整条件。"""
    if not row.get('tail'):
        return [row]
    variants = [row]
    if row.get('side') in ('bid', 'ofr'):
        market = 'ofr' if row['side'] == 'bid' else 'bid'
        for p, q in (('counter_price', 'counter_qty'), ('own_price', 'own_qty')):
            if filled(row.get(p)):
                variants.append({**row, market: row[p], market + '_qty': row.get(q)})
    if row.get('prior'):
        for variant in list(variants):
            # 只保留没有发生变更的另一侧。新报价即使缺量，也不能沿用该侧旧量。
            supplement = {}
            for side in ('bid', 'ofr'):
                if row.get('side') in ('bid', 'ofr') and row['side'] != side:
                    continue
                keys = (side, side + '_qty')
                if not any(filled(variant.get(k)) for k in keys) and any(
                    filled(variant.get(k)) for k in KEYS[10:14] if k not in keys
                ):
                    supplement.update({k: row['prior'][k] for k in keys if filled(row['prior'].get(k))})
            if supplement:
                variants.append({**variant, **supplement})
    return variants


def fields_to_check(row):
    keys = [k for k in KEYS[7:] if filled(row.get(k))]
    if filled(row.get('code')) or filled(row.get('name')):
        keys.insert(0, 'code')
    return keys


def checked(a, b):
    keys = fields_to_check(a)
    best = None
    for alt in visible_values(b):
        values = {k: equivalent(k, a, alt) for k in keys}
        if best is None or sum(values.values()) > sum(best.values()):
            best = values
    return best or {}


def rank(std, act, x, y):
    # 标的命中优先，意图只引导取哪个表；分数仅用于排序，不作为准确率。
    key = bool(std.get('name') or std.get('code'))
    same = bond_match(std, act)
    checks = checked(std, act)
    comparable = sum(v for k, v in checks.items() if k != 'code')
    src = std['intent']
    dest = act['intent']
    priority = 90 if src == dest else 0
    if src == dest and src in ('行情', '成交'):
        priority += 1200
    if src == '行情' and dest == '询价' and act.get('tail') and comparable:
        priority += 1200
    return 10000 * int(key and same) + priority + 100 * comparable + max(1, 20 - abs(x - y))


def assign(g, a):
    """最大权一对一。重复标的也只消耗一条实测记录。"""
    n = max(len(g), len(a))
    if n == 0:
        return []
    cost = [[-rank(g[i], a[j], i, j) if i < len(g) and j < len(a) else 0 for j in range(n)] for i in range(n)]
    u, v, p, way = ([0] * (n + 1) for _ in range(4))
    for i in range(1, n + 1):
        p[0] = i
        j0 = 0
        mins = [10**12] * (n + 1)
        used = [False] * (n + 1)
        while True:
            used[j0] = True
            i0 = p[j0]
            delta = 10**12
            j1 = 0
            for j in range(1, n + 1):
                if used[j]:
                    continue
                cur = cost[i0 - 1][j - 1] - u[i0] - v[j]
                if cur < mins[j]:
                    mins[j] = cur
                    way[j] = j0
                if mins[j] < delta:
                    delta = mins[j]
                    j1 = j
            for j in range(n + 1):
                if used[j]:
                    u[p[j]] += delta
                    v[j] -= delta
                else:
                    mins[j] -= delta
            j0 = j1
            if p[j0] == 0:
                break
        while j0:
            nxt = way[j0]
            p[j0] = p[nxt]
            j0 = nxt
    mapping = {p[j] - 1: j - 1 for j in range(1, n + 1)}
    return [(g[i] if i < len(g) else None, a[mapping[i]] if mapping[i] < len(a) else None) for i in range(n)]
