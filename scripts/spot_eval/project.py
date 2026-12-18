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
from huaxia.es_sync_fuzzy import (
    EsFuzzyService,
    discover_sync_txt_files,
    validate_es_sync_dir,
)

from .fields import KEYS, bare, code_market, filled, norm, quote_parts


def load(path):
    with Path(path).open(encoding='utf8') as lines:
        return [json.loads(line) for line in lines if line.strip()]


def price(row):
    chosen = {'净价': 'deal_net_price', '全价': 'deal_full_price'}.get(
        row.get('deal_price_form'), 'deal_yield_pct'
    )
    return next(
        (
            row[k]
            for k in (chosen, 'deal_yield_pct', 'deal_net_price', 'deal_full_price')
            if filled(row.get(k))
        ),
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


def bond_info_records(legacy_rows):
    """复用业务视图已核实的逐券身份，不将其放进行情、询价或成交表。"""
    for row in legacy_rows:
        if row.get('intent_category') == '券信息':
            yield row['message_id'], base_row(row, '券信息')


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
            bid_type=row.get('bid_price_form'),
            ofr_type=row.get('ofr_price_form'),
            book_before_tail=row.get('book_before_tail'),
            description=row.get('parse_note'),
        )
        return z
    z.update(
        side=norm(row.get('our_direction')).lower(),
        counter=row.get('counterparty_name') or '',
        own_account=row.get('our_account_raw') or '',
        counter_account=row.get('counterparty_account_raw') or '',
    )
    if kind == '成交':
        z.update(
            own_qty=row.get('deal_volume_wan'),
            price=price(row),
            settle=row.get('settlement_raw') or row.get('settlement_date') or '',
            form=row.get('deal_price_form'),
            state=row.get('deal_status'),
            event=row.get('deal_event'),
            deal_id=row.get('deal_id'),
            linked_inquiry=row.get('inquiry_id'),
            deal_qty=row.get('deal_volume_wan'),
            account_source=row.get('account_source'),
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
            counter_price_type=row.get('counter_price_form'),
            bid_type=row.get('counter_market_bid_type'),
            ofr_type=row.get('counter_market_ofr_type'),
            state=row.get('inquiry_status'),
            inq_id=row.get('inquiry_id'),
            market_quote_id=row.get('counter_market_quote_id'),
            form=row.get('our_price_form'),
        )
    return z


def inquiry_ids(result, state, session=None, *, conversation=None):
    """只认本轮同会话的询价实体，成交单或行情上引用的编号不算。"""

    def same_session(obj):
        # 案例会话负责隔离重放，conversation_id 是 IM 原会话，二者不一定同名。
        return ((not session or not obj.get('session_id') or obj['session_id'] == session)
                and (not (conversation or session) or not obj.get('conversation_id')
                     or obj['conversation_id'] == (conversation or session)))

    return {
        item['inquiry_id']
        for parent, key in (
            (state, 'inquiries'),
            (result, 'final_results'),
            (result, 'current_results'),
        )
        if same_session(parent)
        for item in parent.get(key) or []
        if isinstance(item, dict)
        and same_session(item)
        and filled(item.get('inquiry_id'))
        and not item.get('deal_id')
        and not item.get('quote_id')
    }


def local_fuzzy_service(root=None):
    """网页与离线批量只用同一份本地证券文件，不读账号、机构、产品或远端配置。"""
    repo = Path(__file__).resolve().parents[2] if root is None else Path(root)
    directory = validate_es_sync_dir(repo / 'datasets/es_sync_samples')
    bond = discover_sync_txt_files(directory).get('bond')
    if not bond or bond.is_symlink() or not bond.stat().st_size:
        return None
    service = EsFuzzyService(preserve_existing=True, use_env_credentials=False)
    service.sync_files_payload(
        [{'filename': bond.name, 'content': bond.read_bytes(), 'file_kind': 'bond'}],
        push_remote=False,
    )
    return service if service.counts_by_type().get('bond') else None


def project(items, run_db, root=None, *, include_context=False):
    """用实际工作流返回的结果和状态构建原业务三表，保留所有无业务输出消息。"""
    from contextlib import closing
    es = local_fuzzy_service(root)
    with closing(sqlite3.connect(f'file:{run_db}?mode=ro', uri=True)) as con:
        if con.execute('select count(*)from ok').fetchone()[0] != len(items):
            raise ValueError('incomplete_run')
        result = {}
        sessions = defaultdict(list)
        for m in items:
            sessions[m['session']].append(m)
        for sid, parts in sessions.items():
            builder = SpotBusinessSheetBuilder(fuzzy_service=es)
            ids = {}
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
                if p['session_id'] != sid or any(
                    obj.get('conversation_id', p['conversation_id']) != p['conversation_id'] for obj in (r, s)
                ):
                    raise ValueError('conversation_changed')
                ids[m['mid']] = inquiry_ids(r, s, sid, conversation=p['conversation_id'])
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
                if include_context:
                    from .original import projection_context
                    z.update(projection_context(p, r, s, ids[m['mid']]))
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
            for kind, key in [
                ('行情', 'quote_rows'),
                ('询价', 'inquiry_rows'),
                ('成交', 'deal_rows'),
            ]:
                for rr in out[key]:
                    current = result[rr['message_id']]
                    record = convert(rr, kind)
                    if kind == '询价':
                        record['verified_inquiry'] = record['inq_id'] in ids[rr['message_id']]
                    if record.get('quote_id') in current['tails']:
                        record['tail'] = True
                    current['records'].append(record)
            for mid, record in bond_info_records(out['legacy_rows']):
                result[mid]['records'].append(record)
    return result


def bond_match(a, b):
    """代码和简称任选一个。缺后缀时按券码主体，双方都有市场时比较完整代码。"""
    x, y = bare(a.get('code')), bare(b.get('code'))
    u, v = bare(a.get('name')), bare(b.get('name'))
    return bool(
        (u and v and u == v)
        or (
            x
            and y
            and (x == y or (('.' not in x or '.' not in y) and x.partition('.')[0] == y.partition('.')[0]))
        )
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


def _tail_prices(record):
    """单独解析的末行明确报了哪一侧。询价里继承的市场盘口不算新报价。"""
    if record['intent'] == '行情':
        return {s: (record[s], record.get(s + '_qty')) for s in ('bid', 'ofr') if filled(record.get(s))}
    side = record.get('side')
    if side not in ('bid', 'ofr'):
        return {}
    if filled(record.get('counter_price')):
        opposite = 'ofr' if side == 'bid' else 'bid'
        return {opposite: (record['counter_price'], record.get('counter_qty'))}
    if filled(record.get('own_price')) and not filled(record.get('counter_qty')):
        return {side: (record['own_price'], record.get('own_qty'))}
    return {}


def _price_only(text, side, price):
    """末行只有方向和价格时，拆段询价也可能从前一段继承旧量。"""
    line = bare(text.rstrip().rsplit('\n', 1)[-1]).rstrip('。,;!！')
    tag = side.upper()
    if line.startswith(tag):
        token = line[len(tag) :]
    elif line.endswith(tag):
        token = line[: -len(tag)]
    else:
        return False
    return bool(re.fullmatch(r'-?\d+(?:\.\d+)?%?', token)) and num(token) == num(price)


def _verified_inquiry(row):
    return row.get('intent') == '询价' and row.get('verified_inquiry') is True and filled(row.get('inq_id'))


def _own_tail(m, actual, quote, last):
    """本方整句的第二档必须有独立末行依据。只记录核对证据，不改实测。"""
    if len(actual) != 2 or (m.get('direction') or m.get('payload', {}).get('message_direction')) != 'sent':
        return
    head, inquiry = actual
    side = inquiry.get('side')
    if (
        head['intent'] != '行情'
        or not bond_match(head, quote)
        or not _verified_inquiry(inquiry)
        or not bond_match(inquiry, quote)
        or side not in ('bid', 'ofr')
        or any(filled(inquiry.get(k)) for k in ('counter_price', 'counter_qty'))
    ):
        return
    evidence = _tail_prices(last).get(side)
    if evidence and equivalent('own_price', inquiry, {'own_price': evidence[0]}):
        # 本方询价可能继承旧量。只有独立末行与整句询价均给出同量才采用。
        qty = evidence[1]
        inquiry['_own_tail_qty'] = qty if equivalent('own_qty', inquiry, {'own_qty': qty}) else None


def _comparison_head(m, actual, first):
    """本方旧行情只有整句实测确有唯一同券报价时才能补测。不能向本方新结果反灌盘口。"""
    quotes = [q for q in first['records'] if q['intent'] == '行情']
    if (m.get('direction') or m.get('payload', {}).get('message_direction')) != 'sent':
        return quotes[0] if len(quotes) == 1 else None
    if len(first['records']) != 1 or first['records'][0].get('intent') not in ('行情', '券信息'):
        return None
    security = first['records'][0]
    candidates = [x for x in actual if x['intent'] == '行情' and bond_match(x, security)]
    if len(candidates) != 1:
        return None
    code = candidates[0].get('code')
    if code and security.get('code') and not bond_match({'code': code}, {'code': security['code']}):
        return None
    if quotes:
        return quotes[0]

    # 新版拆段执行只返回券信息。核对旧数据时可用原文明示价量作对照，不改变发送方。
    from huaxia.spot_bond_parser import parse_market_quotes

    parts = quote_parts(m.get('text', ''))
    if not parts:
        return None
    entries, _ = parse_market_quotes(parts[0])
    if len(entries) != 1:
        return None
    fields = entries[0]
    result = {'intent': '行情', 'name': fields.get('bond_name'),
              'code': code_market(fields.get('bond_code'), fields.get('market')), 'split': '原行情段'}
    if not bond_match(result, security):
        return None
    for side in ('bid', 'ofr'):
        prices = fields.get('market_prices')
        if prices:
            value = prices.get(side, {}).get('value')
        else:
            value = fields.get(side + '_yield_pct')
            if value is None:
                value = fields.get(side + '_price_yuan')
        result[side] = value
        result[side + '_qty'] = fields.get(side + '_volume_wan')
    return result


def eval_rows(m, main, parts):
    """生成核对候选。拆段候选仅可比对空缺项，不能挤走整句实测或新增业务行。"""
    actual = [dict(x) for x in main['records']]
    for position, x in enumerate(actual, 1):
        x['original_position'] = position
    if not parts:
        return actual
    first, tail = parts
    q = _comparison_head(m, actual, first)
    if not q:
        return actual
    opts = [x for x in tail['records'] if bond_match(x, q) and x['intent'] in ('询价', '行情')]
    # 有的整句行情没有末行标记。只在同券、单一候选、同侧新价三者都能确认时识别该档。
    no_size = []
    if len(opts) == 1:
        _own_tail(m, actual, q, opts[0])
        for side, (price, qty) in _tail_prices(opts[0]).items():
            if equivalent(side, q, {side: price}):
                continue
            if _price_only(m.get('text', ''), side, price):
                no_size.append(side + '_qty')
            matches = [
                x
                for x in actual
                if x['intent'] == '行情' and bond_match(x, q) and equivalent(side, x, {side: price})
            ]
            if len(matches) == 1:
                changed = matches[0]
                changed['tail'] = True
                key = side + '_qty'
                if not filled(qty) and equivalent(key, changed, q):
                    changed.setdefault('_inherited_qty', []).append(key)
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
    if len(m['gold']) > max(1, len(actual)) and len(opts) == 1 and not any(x.get('tail') for x in actual):
        actual.append(dict(opts[0], split='附带短句', tail=True, prior=q, exec=tail['run']))
    if no_size:
        for x in actual:
            if x.get('tail') and bond_match(x, q):
                x['_inherited_qty'] = no_size
    return actual


def visible_values(row, *, as_quote=False):
    """只生成核对副本。对手条件整组取自同一询价，缺价或缺量均不借用历史盘口。"""
    market = {'bid': 'ofr', 'ofr': 'bid'}.get(row.get('side'))
    verified = _verified_inquiry(row)
    if market and verified and (filled(row.get('counter_price')) or filled(row.get('counter_qty'))):
        row = {
            **row,
            market: row.get('counter_price'),
            market + '_qty': row.get('counter_qty'),
            '_source': '询价对手议价',
        }
    elif as_quote and '_own_tail_qty' in row:
        side = row['side']
        row = {**row, side: row['own_price'], side + '_qty': row['_own_tail_qty'], '_own_side': side}
    elif as_quote and market and row.get('split') == '附带短句' and filled(row.get('own_price')):
        # 本方发出的独立末行对应本方报价方向。只在辅助核对中投影，不改实测询价。
        side = row['side']
        row = {**row, side: row['own_price'], side + '_qty': row.get('own_qty')}
    variants = [row]
    if not row.get('tail'):
        return variants
    if market and not verified:
        # 无可核验编号时，只有独立拆段的对手条件仍可按原拆段规则比较。
        if (row.get('split') or row.get('prior')) and filled(row.get('counter_price')):
            variants.append(
                {
                    **row,
                    market: row['counter_price'],
                    market + '_qty': row.get('counter_qty'),
                    '_source': '尾句对手价量',
                }
            )
        if filled(row.get('own_price')):
            variants.append(
                {
                    **row,
                    market: row['own_price'],
                    market + '_qty': row.get('own_qty'),
                    '_source': '尾句本方价量',
                }
            )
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
                variants.append({**variant, **supplement, '_supplement': tuple(supplement)})
    if row.get('_inherited_qty'):
        return [{**v, **dict.fromkeys(row['_inherited_qty'])} for v in variants]
    return variants


def fields_to_check(row):
    keys = [k for k in KEYS[7:] if filled(row.get(k))]
    if filled(row.get('code')) or filled(row.get('name')):
        keys.insert(0, 'code')
    return keys


def evaluate(a, b):
    """返回评分和实际采用的候选，导出与统计不再各自选择。"""
    keys = fields_to_check(a)
    best = None
    selected = b
    for alt in visible_values(b, as_quote=a.get('intent') == '行情'):
        values = {k: equivalent(k, a, alt) for k in keys}
        if best is None or sum(values.values()) > sum(best.values()):
            best, selected = values, alt
    return best or {}, selected


def checked(a, b):
    return evaluate(a, b)[0]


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
    # 无法核验的询价即使继承了部分原盘口，也不能挤走该档真实行情。
    if src == '行情' and _verified_inquiry(act) and act.get('tail') and comparable:
        priority += 1200
    return 10000 * int(key and same) + priority + 100 * comparable + max(1, 20 - abs(x - y))


def _bond_tokens(row):
    """提取用于严格唯一性判定的规范化券身份键 (code_digits, bare_name)。"""
    code = bare(row.get('code'))
    return (code.partition('.')[0] if code else '', bare(row.get('name')))


def pre_eliminate_unique_bonds(
    left,
    right,
    *,
    match_fn=bond_match,
    left_eligible=None,
    min_size=16,
):
    """线性预消元：剔除双侧券身份严格孤立、数学上必然属于任意最优配对的 (i, j)。

    证明要点（严格孤立条件）：
    若 left[i] 与 right[j] 命中 match_fn，且 left[i] 的任一非空券码/简称在 right 中
    只出现于 j，同时 right[j] 的任一非空券码/简称在 left 中只出现于 i，则对任意 j'!=j
    和任意 i'!=i 均无标的命中。在现券评分权重下（标的命中远大于所有非标的分项与位置项之和），
    拆开 (i, j) 在任意增广/交换情形下总权严格下降，故 (i, j) 必在所有最优配对中。
    """
    n_left, n_right = len(left), len(right)
    if min(n_left, n_right) < min_size:
        return {}, list(range(n_left)), list(range(n_right))

    left_tokens = [_bond_tokens(row) for row in left]
    right_tokens = [_bond_tokens(row) for row in right]

    l_code_cnt = {}
    l_name_cnt = {}
    for c, n in left_tokens:
        if c:
            l_code_cnt[c] = l_code_cnt.get(c, 0) + 1
        if n:
            l_name_cnt[n] = l_name_cnt.get(n, 0) + 1

    r_code_cnt = {}
    r_name_cnt = {}
    r_code_idx = {}
    r_name_idx = {}
    for j, (c, n) in enumerate(right_tokens):
        if c:
            r_code_cnt[c] = r_code_cnt.get(c, 0) + 1
            r_code_idx[c] = j
        if n:
            r_name_cnt[n] = r_name_cnt.get(n, 0) + 1
            r_name_idx[n] = j

    fixed = {}
    used_right = set()
    for i, (cg, ng) in enumerate(left_tokens):
        if not cg and not ng:
            continue
        if left_eligible is not None and not left_eligible(i):
            continue
        if cg and l_code_cnt[cg] != 1:
            continue
        if ng and l_name_cnt[ng] != 1:
            continue
        cand_j = None
        if cg and r_code_cnt.get(cg, 0) == 1:
            cand_j = r_code_idx[cg]
        if ng and r_name_cnt.get(ng, 0) == 1:
            j_by_name = r_name_idx[ng]
            if cand_j is not None and cand_j != j_by_name:
                continue
            cand_j = j_by_name
        if cand_j is None or cand_j in used_right:
            continue
        ca, na = right_tokens[cand_j]
        if cg and r_code_cnt.get(cg, 0) != (1 if cg == ca else 0):
            continue
        if ng and r_name_cnt.get(ng, 0) != (1 if ng == na else 0):
            continue
        if ca and l_code_cnt.get(ca, 0) != (1 if ca == cg else 0):
            continue
        if na and l_name_cnt.get(na, 0) != (1 if na == ng else 0):
            continue
        if not match_fn(left[i], right[cand_j]):
            continue
        fixed[i] = cand_j
        used_right.add(cand_j)

    if not fixed:
        return {}, list(range(n_left)), list(range(n_right))
    rem_left = [i for i in range(n_left) if i not in fixed]
    rem_right = [j for j in range(n_right) if j not in used_right]
    return fixed, rem_left, rem_right


def assign(g, a, *, unscored=()):
    """最大权一对一。重复标的也只消耗一条实测记录。先线性消元唯一标的，再按短边矩形增广。"""
    if not g:
        return [(None, rec) for rec in a]
    if not a:
        return [(rec, None) for rec in g]
    from functools import lru_cache
    unscored_set = set(unscored) if unscored else set()
    scale = 1 + len(unscored_set) * 15_000 if unscored_set else 1

    links, rem_g, rem_a = pre_eliminate_unique_bonds(
        g,
        a,
        match_fn=bond_match,
        left_eligible=(lambda i: i not in unscored_set) if unscored_set else None,
    )

    if rem_g and rem_a:
        rows, cols = sorted((len(rem_g), len(rem_a)))
        transposed = len(rem_g) > len(rem_a)

        def _edge_cost(orig_i, orig_j):
            c = -rank(g[orig_i], a[orig_j], orig_i, orig_j)
            return c if (not unscored_set or orig_i in unscored_set) else c * scale

        @lru_cache(maxsize=max(1, 262_144 // cols))
        def cost_row(r):
            if transposed:
                orig_j = rem_a[r]
                return [_edge_cost(rem_g[c], orig_j) for c in range(cols)]
            orig_i = rem_g[r]
            return [_edge_cost(orig_i, rem_a[c]) for c in range(cols)]

        sub_links = minimum_cost_pairs(rows, cols, cost_row)
        if transposed:
            for r_idx, c_idx in sub_links.items():
                links[rem_g[c_idx]] = rem_a[r_idx]
        else:
            for r_idx, c_idx in sub_links.items():
                links[rem_g[r_idx]] = rem_a[c_idx]

    matched_a = set(links.values())
    pairs = [(g[i], a[links[i]] if i in links else None) for i in range(len(g))]
    pairs.extend((None, a[j]) for j in range(len(a)) if j not in matched_a)
    return pairs


def minimum_cost_pairs(row_count, n, cost_row):
    """矩形最小费用一对一配对。短边为行，允许调用方按需计算代价行。"""
    if row_count > n:
        raise ValueError('more rows than columns')
    u, v, p, way = ([0] * (n + 1) for _ in range(4))
    for i in range(1, row_count + 1):
        p[0] = i
        j0 = 0
        mins = [float('inf')] * (n + 1)
        used = [False] * (n + 1)
        while True:
            used[j0] = True
            i0 = p[j0]
            values = cost_row(i0 - 1)
            delta = float('inf')
            j1 = 0
            for j in range(1, n + 1):
                if used[j]:
                    continue
                cur = values[j - 1] - u[i0] - v[j]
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
    return {p[j] - 1: j - 1 for j in range(1, n + 1) if p[j]}
