"""现券统一展示投影（供 18182 跑批页面导出与 scripts/spot_eval/original.py 共享）。

职责：在不改变底层工作流状态机、三表账本与 Quebee MQ 的前提下，消除 18182 跑批展示导出
与逐消息核对（original.py）之间的口径分裂：
1. 同条消息「行情卡片 + 尾句定向给你/给我」（#154/#394/#435/#486/#494）：将关联询价的对手定向价量
   （counter_price / counter_qty）按本方方向对侧投影到展示行的市场 bid/ofr 列，不再留空或仅留原盘口。
2. 对手单边无本方参与的行情续报（#426/#427）：工作流内部用询价载体承接数量累计，展示层统一归为
   「行情」、清空本方方向，并将对手续报价量落入对应市场侧。
"""
from __future__ import annotations

import re

from huaxia.bond_parser.business_view import format_business_price

_DIRECTED_OFFER_TAIL_RE = re.compile(r'给你|给我')
_DIRECTED_OFFER_BLOCK_RE = re.compile(r'不|没|别|若|如果|吗|[?？]')
_MARKET_UPDATE_BLOCK_RE = re.compile(r'给你|给我|你|我|成交|done|tkn|gvn|[吗？?]', re.I)


def _filled(v) -> bool:
    return v is not None and str(v).strip() != ''


def _bare(v) -> str:
    return re.sub(r'\s+', '', str(v or '')).upper()


def _same_bond(a: dict, b: dict) -> bool:
    x, y = _bare(a.get('code')), _bare(b.get('code'))
    u, v = _bare(a.get('name')), _bare(b.get('name'))
    return bool(
        (u and v and u == v)
        or (x and y and (x == y or (('.' not in x or '.' not in y) and x.partition('.')[0] == y.partition('.')[0])))
    )


def bind_directed_counter_offers(message: dict, result: dict, state: dict) -> dict[str, str]:
    """同句定向提议只在新行情与已确认目标之间建立展示关联，不修改盘口或询价。"""
    if message.get('message_direction') != 'received' or result.get('issues') or result.get('deal_results'):
        return {}
    analysis = result.get('message_analysis') or {}
    quotes = {q['quote_id'] for q in result.get('quote_results', []) if isinstance(q, dict) and q.get('quote_id')}
    targets = set(analysis.get('target_inquiry_ids') or [])
    if not quotes or not targets or analysis.get('gate_reasons'):
        return {}
    lines = (message.get('raw_text') or '').strip().splitlines()
    if not lines or not _DIRECTED_OFFER_TAIL_RE.search(lines[-1]) or _DIRECTED_OFFER_BLOCK_RE.search(lines[-1]):
        return {}
    pairs = []
    mid = message.get('message_id')
    inquiries = state.get('inquiries') or []
    if not inquiries:
        inquiries = [
            x for k in ('current_results', 'final_results')
            for x in (result.get(k) or [])
            if isinstance(x, dict) and x.get('inquiry_id')
        ]
    seen_iids: set[str] = set()
    for inq in inquiries:
        if not isinstance(inq, dict):
            continue
        iid = inq.get('inquiry_id')
        if not iid or iid in seen_iids or iid not in targets or inq.get('updated_message_id') != mid:
            continue
        seen_iids.add(iid)
        links = quotes.intersection(inq.get('related_quote_ids') or ())
        if len(links) == 1:
            pairs.append((next(iter(links)), iid))
    return dict(pairs) if len(pairs) == 1 else {}


def detect_market_update_inquiry_ids(
    message: dict,
    result: dict,
    state: dict,
    allowed_ids: set[str] | None = None,
) -> set[str]:
    """识别内部用询价编号承接、实为对手单边行情续报的记录（零本方参与），展示层统一归为「行情」。"""
    analysis = result.get('message_analysis') or {}
    if (message.get('message_direction') != 'received'
            or analysis.get('primary_intent') != 'COUNTER_QUOTE'
            or result.get('issues') or result.get('quote_results') or result.get('deal_results')):
        return set()
    raw_text = message.get('raw_text') or ''
    if _MARKET_UPDATE_BLOCK_RE.search(raw_text):
        return set()
    target_ids = set(analysis.get('target_inquiry_ids') or [])
    sources = state.get('sources') or {}
    inquiries = state.get('inquiries') or []
    if not inquiries:
        inquiries = [
            x for k in ('current_results', 'final_results')
            for x in (result.get(k) or [])
            if isinstance(x, dict) and x.get('inquiry_id')
        ]
    found: set[str] = set()
    for inq in inquiries:
        if not isinstance(inq, dict):
            continue
        iid = inq.get('inquiry_id')
        if not iid or iid not in target_ids:
            continue
        if allowed_ids is not None and iid not in allowed_ids:
            continue
        f = inq.get('fields') or {}
        if sources:
            all_received = bool(inq.get('source_message_ids')) and all(
                (sources.get(mid) or {}).get('message_direction') == 'received' for mid in inq['source_message_ids']
            )
        else:
            all_received = not inq.get('our_participated')
        if (not inq.get('created_by_our')
                and f.get('counter_market_quote_id')
                and f.get('counter_yield_pct') is not None
                and f.get('counter_volume_wan') is not None
                and not any(_filled(f.get(k)) for k in ('yield_pct', 'volume_wan', 'net_price', 'full_price', 'our_account_raw'))
                and all_received):
            found.add(iid)
    return found


def project_spot_display_records(records: list[dict], message: dict, result: dict, state: dict) -> list[dict]:
    """对 18182 跑批展示记录执行与 original.py / visible_values 同口径的无副作用展示投影。"""
    if not records or not isinstance(message, dict) or not isinstance(result, dict):
        return records
    st = state if isinstance(state, dict) else {}
    market_updates = detect_market_update_inquiry_ids(message, result, st)
    bindings = bind_directed_counter_offers(message, result, st)

    offers = {
        r['inq_id']: r for r in records
        if r.get('intent') == '询价' and r.get('verified_inquiry') and r.get('inq_id')
    }
    def _clean_price_types(item: dict) -> dict:
        if item.get('intent') == '券信息':
            return item
        if item.get('intent') == '询价' and not _filled(item.get('own_price_type')) and _filled(item.get('form')):
            item['own_price_type'] = item.get('form')
        for pk in ('own_price', 'bid', 'ofr'):
            if not _filled(item.get(pk)):
                item[pk + '_type'] = None
        return item

    projected: list[dict] = []
    for rec in records:
        row = dict(rec)
        if row.get('intent') == '询价':
            market_side = {'bid': 'ofr', 'ofr': 'bid'}.get(row.get('side'))
            has_counter = _filled(row.get('counter_price')) or _filled(row.get('counter_qty'))
            if row.get('inq_id') in market_updates:
                # 对手单边行情续报：归为「行情」并将对手续报价量落入对应市场侧
                if market_side and has_counter:
                    row[market_side] = row.get('counter_price')
                    row[market_side + '_qty'] = row.get('counter_qty')
                    if row.get('counter_price_type'):
                        row[market_side + '_type'] = row.get('counter_price_type')
                row['intent'] = '行情'
                row['side'] = None
                row['_source'] = '对手单边行情续报，未收到本方价量'
            elif market_side and row.get('verified_inquiry') and has_counter:
                # 已核验询价携带对手定向议价（#154/#394/#435/#486/#494 等）：按 visible_values 同口径
                # 整组投影到对侧市场列，避免 18182 页面展示与导出表对侧价量留空或停留在旧盘口
                row[market_side] = row.get('counter_price')
                row[market_side + '_qty'] = row.get('counter_qty')
                if row.get('counter_price_type'):
                    row[market_side + '_type'] = row.get('counter_price_type')
                row['_source'] = '询价对手议价'
        elif row.get('intent') == '行情' and row.get('quote_id') in bindings:
            offer = offers.get(bindings[row['quote_id']])
            if offer and _same_bond(offer, row):
                side = {'bid': 'ofr', 'ofr': 'bid'}.get(offer.get('side'))
                if side and _filled(offer.get('counter_price')) and _filled(offer.get('counter_qty')):
                    has_prior_full = (
                        _filled(row.get(side)) and _filled(row.get(side + '_qty'))
                        and (row.get(side), row.get(side + '_qty')) != (offer.get('counter_price'), offer.get('counter_qty'))
                    )
                    if has_prior_full:
                        projected.append(_clean_price_types({**row, '_source': '同一报价的原盘口'}))
                    row[side] = offer['counter_price']
                    row[side + '_qty'] = offer['counter_qty']
                    if offer.get('counter_price_type'):
                        row[side + '_type'] = offer['counter_price_type']
                    row['_source'] = '同条同券定向议价，关联询价 ' + str(offer['inq_id'])
        before = row.get('book_before_tail')
        if before and row.get('intent') == '行情':
            head = {**row, '_source': '同一报价的原盘口'}
            head.pop('book_before_tail', None)
            for side in ('bid', 'ofr'):
                leg = (before.get('market_prices') or {}).get(side)
                head[side + '_qty'] = before.get(side + '_volume_wan')
                if leg:
                    head[side] = leg.get('value')
                    head[side + '_type'] = {'N': '净价', 'F': '全价', 'Y': '收益率'}.get(leg.get('kind'))
                else:
                    head[side] = format_business_price(
                        before.get(side + '_yield_pct'),
                        price_notation=before.get('price_notation'),
                    )
                    head[side + '_type'] = '收益率' if _filled(head[side]) else None
                    if head[side] is None and before.get(side + '_price_yuan') is not None:
                        head[side] = before.get(side + '_price_yuan')
                        head[side + '_type'] = before.get(side + '_price_form') or head.get(side + '_type')
            legs = ('bid', 'bid_qty', 'ofr', 'ofr_qty', 'bid_type', 'ofr_type')
            if any(_filled(head.get(k)) for k in legs) and any(head.get(k) != row.get(k) for k in legs):
                projected.append(_clean_price_types(head))
                row['_source'] = '同一报价的末句更新'
                # 末句只改一侧，同句原始盘口未动的另一侧仍可展示；绝不补到已改价的一侧。
                for side, opposite in (('bid', 'ofr'), ('ofr', 'bid')):
                    if (not _filled(row.get(side)) and not _filled(row.get(side + '_qty'))
                            and _filled(row.get(opposite)) and _filled(head.get(side))):
                        for k in (side, side + '_type', side + '_qty'):
                            row[k] = head.get(k)
                        break
        projected.append(_clean_price_types(row))
    return projected
