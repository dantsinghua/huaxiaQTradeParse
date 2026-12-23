"""原始消息核对。先独立生成整句业务快照，随后才载入标注并按消息逐档核对。"""
from __future__ import annotations

from collections import Counter
import re

from huaxia.bond_parser.business_view import _extract_price_and_form, format_business_price
from .bank_review import adjudicate
from .fields import bare, code_market, filled
from .project import bond_match, equivalent, ordered_bond_pairs, pre_eliminate_unique_bonds, visible_values


MESSAGE = ('发送方', '接收方', '序号', '消息发送时间', '消息原文')
FIELDS = {
    'intent': '意图', 'side': '本方方向', 'own_price': '本方价格', 'own_price_type': '价格类型',
    'own_qty': '本方量', 'bid': '市场bid', 'bid_type': 'bid类型', 'bid_qty': '市场bid量',
    'ofr': '市场ofr', 'ofr_type': 'ofr类型', 'ofr_qty': 'ofr量', 'price': '成交价',
    'deal_qty': '成交量', 'counter': '对手方', 'counter_account': '对手方户',
    'own_account': '本方户', 'settle': '清算时间',
}


def _inquiry_snapshot(iid, fields):
    """取本轮已关联询价，未关联的全会话焦点不得替补。"""
    own, own_type = _extract_price_and_form(fields, 'our')
    counter, counter_type = _extract_price_and_form(fields, 'counter')
    rec = {
        'intent': '询价', 'inq_id': iid, 'verified_inquiry': True,
        'side': fields.get('our_direction'), 'own_price': own, 'form': own_type,
        'own_qty': fields.get('volume_wan'), 'counter_price': counter,
        'counter_price_type': counter_type, 'counter_qty': fields.get('counter_volume_wan'),
        'own_account': fields.get('our_account_raw'), 'counter_account': fields.get('counterparty_account_raw'),
        'code': fields.get('bond_code'), 'name': fields.get('bond_name'),
        'counter': fields.get('counterparty_institution_raw'), 'settle': fields.get('settlement_raw'),
    }
    for side in ('bid', 'ofr'):
        leg = (fields.get('counter_market_prices') or {}).get(side) or {}
        rec[side] = leg.get('value') if leg else fields.get('counter_market_' + side + '_yield_pct')
        rec[side + '_type'] = {'N': '净价', 'F': '全价', 'Y': '收益率'}.get(leg.get('kind')) if leg else '收益率'
        rec[side + '_qty'] = fields.get('counter_market_' + side + '_volume_wan')
    return _display(rec)


def _display(record):
    """对手议价与行情择同一侧的完整价量组，绝不按标注选择显示值。"""
    if record.get('intent') == '券信息':
        return {k: record[k] for k in ('intent', 'code', 'name', 'risk', 'source') if k in record}
    row = dict(visible_values(record)[0])
    if row.get('_source'):
        side = {'bid': 'ofr', 'ofr': 'bid'}.get(row.get('side'))
        if side:
            row[side + '_type'] = row.get('counter_price_type')
    if row.get('intent') == '询价':
        row['own_price_type'] = row.get('form')
    for k in ('own_price', 'bid', 'ofr'):
        if not filled(row.get(k)):
            row[k + '_type'] = None
    return row


def bind_counter_offers(message, result, state):
    """同句定向提议只在新行情与已确认目标之间建立展示关联，不修改盘口或询价。"""
    if message.get('message_direction') != 'received' or result.get('issues') or result.get('deal_results'):
        return {}
    analysis = result.get('message_analysis') or {}
    quotes = {q['quote_id'] for q in result.get('quote_results', []) if q.get('quote_id')}
    targets = set(analysis.get('target_inquiry_ids') or [])
    if not quotes or not targets or analysis.get('gate_reasons'):
        return {}
    # 排除没有定向提议的纯行情刷新；真实编号关联和本轮改动缺一不可。
    text = (message.get('raw_text') or '').strip().splitlines()
    if not text or not re.search('给你|给我', text[-1]) or re.search('不|没|别|若|如果|吗|[?？]', text[-1]):
        return {}
    pairs = []
    for i in state.get('inquiries', []):
        if i.get('inquiry_id') not in targets or i.get('updated_message_id') != message.get('message_id'):
            continue
        links = quotes.intersection(i.get('related_quote_ids') or ())
        if len(links) == 1:
            pairs.append((next(iter(links)), i['inquiry_id']))
    return dict(pairs) if len(pairs) == 1 else {}


def projection_context(message, result, state, ids):
    """将当轮可追溯的工作流字段限定到当前会话、本次目标和关联行情。"""
    analysis = result.get('message_analysis') or {}
    receipt_confirmations = []
    if result.get('message_intents') != ['DUPLICATE_IGNORED']:
        seen_rc_ids = set()
        for rc in analysis.get('receipt_confirmations') or ():
            if (isinstance(rc, dict) and rc.get('status') == 'confirmed'
                    and rc.get('counts_as_deal') is False
                    and (rc.get('original_deal_id') or rc.get('deal_id'))):
                did = str(rc.get('original_deal_id') or rc.get('deal_id'))
                receipt_confirmations.append(rc)
                seen_rc_ids.add(did)
        deal_res_ids = {
            str(d.get('deal_id'))
            for d in result.get('deal_results') or ()
            if isinstance(d, dict) and d.get('deal_id')
        }
        live_deals = {
            str(d['deal_id']): d
            for d in state.get('deals') or ()
            if isinstance(d, dict) and d.get('deal_id')
        }
        for rev in analysis.get('deal_revisions') or ():
            if not isinstance(rev, dict) or rev.get('status') != 'confirmed':
                continue
            did = str(rev.get('deal_id') or '')
            if not did or did in seen_rc_ids or did in deal_res_ids or did not in live_deals:
                continue
            live = live_deals[did]
            receipt_confirmations.append({
                'deal_id': did,
                'original_deal_id': did,
                'inquiry_id': live.get('inquiry_id') or rev.get('inquiry_id') or '',
                'status': 'confirmed',
                'counts_as_deal': False,
                'receipt_kind': 'revision_confirmed',
                'version': live.get('version', rev.get('version', 1)),
                'fields': dict(live.get('fields') or {}),
            })
            seen_rc_ids.add(did)
    target_ids = set(analysis.get('target_inquiry_ids') or [])
    target_ids.update(d.get('inquiry_id') for d in result.get('deal_results') or [])
    target_ids.update(rc.get('inquiry_id') for rc in receipt_confirmations if rc.get('inquiry_id'))
    sources = state.get('sources') or {}
    targets, market_updates = {}, set()
    for i in state.get('inquiries', []):
        iid = i.get('inquiry_id')
        if iid not in target_ids or iid not in ids:
            continue
        f = i['fields']
        targets[iid] = f
        # 内部用询价编号承接的单向对手行情仍是行情。不可把推断的我方方向当成本方真实指令。
        if (message.get('message_direction') == 'received' and analysis.get('primary_intent') == 'COUNTER_QUOTE'
                and not result.get('issues') and not result.get('quote_results') and not result.get('deal_results')
                and not i.get('created_by_our') and f.get('counter_market_quote_id')
                and f.get('counter_yield_pct') is not None and f.get('counter_volume_wan') is not None
                and not any(filled(f.get(k)) for k in ('yield_pct', 'volume_wan', 'net_price', 'full_price', 'our_account_raw'))
                and not re.search(r'给你|给我|你|我|成交|done|tkn|gvn|[吗？?]', message.get('raw_text') or '', re.I)
                and i.get('source_message_ids')
                and all((sources.get(mid) or {}).get('message_direction') == 'received'
                        for mid in i['source_message_ids'])):
            market_updates.add(iid)
    return dict(targets=targets, market_updates=sorted(market_updates), intent_label=analysis.get('primary_intent_cn') or '',
                reported_deal=analysis.get('reported_deal'), sale_quote_id=analysis.get('sale_quote_id'),
                pending_account=analysis.get('pending_account'),
                pending_account_scope=analysis.get('pending_account_scope'),
                receipt_confirmations=receipt_confirmations,
                bindings=bind_counter_offers(message, result, state))


def business_rows(event):
    """按真实报价、询价、成交编号分行，保留成交时点的本方报价与成交量的区别。"""
    targets = event.get('targets') or {}
    offers = {x['inq_id']: x for x in event['records'] if x.get('verified_inquiry') and x.get('inq_id')}
    result = []
    for record in event['records']:
        row = _display(record)
        if row['intent'] == '询价' and row.get('inq_id') in targets:
            if row['inq_id'] in event.get('market_updates', ()):
                row.update(intent='行情', side=None, _source='对手单边行情续报，未收到本方价量')
            elif not filled(row.get('own_price')):
                # 旧三表将追问时的在谈报价隐藏。逐消息快照按当轮实际状态保留原价，不从市场推断。
                price, form = _extract_price_and_form(targets[row['inq_id']], 'our')
                if price is not None:
                    row.update(own_price=price, own_price_type=form, _source='工作流当轮在谈报价，待议价')
        offer = offers.get(event.get('bindings', {}).get(row.get('quote_id')))
        if row['intent'] == '行情' and offer and bond_match(offer, row):
            side = {'bid': 'ofr', 'ofr': 'bid'}.get(offer.get('side'))
            if side and filled(offer.get('counter_price')) and filled(offer.get('counter_qty')):
                row['_prior_leg'] = (side, row.get(side), row.get(side + '_qty'))
                # 两个时点均有独立的价型、价格和量才保留两组完整盘口。
                if (all(filled(row.get(side + suffix)) for suffix in ('', '_type', '_qty'))
                        and filled(offer.get('counter_price_type')) and (row[side], row.get(side + '_qty')) !=
                        (offer['counter_price'], offer['counter_qty'])):
                    result.append({**row, '_source': '同一报价的原盘口'})
                row[side], row[side + '_qty'] = offer['counter_price'], offer['counter_qty']
                row[side + '_type'] = offer.get('counter_price_type')
                row['_source'] = '同条同券定向议价，关联询价 ' + offer['inq_id']
        before = row.get('book_before_tail')
        if before and row.get('intent') == '行情':
            head = {**row, '_source': '同一报价的原盘口'}
            for side in ('bid', 'ofr'):
                leg = (before.get('market_prices') or {}).get(side)
                head[side + '_qty'] = before.get(side + '_volume_wan')
                if leg:
                    head[side] = leg.get('value')
                    head[side + '_type'] = {'N': '净价', 'F': '全价', 'Y': '收益率'}.get(leg.get('kind'))
                else:
                    head[side] = format_business_price(before.get(side + '_yield_pct'),
                                                       price_notation=before.get('price_notation'))
                    head[side + '_type'] = '收益率' if head[side] is not None else None
                    if head[side] is None:
                        head[side] = before.get(side + '_price_yuan')
            legs = ('bid', 'bid_qty', 'ofr', 'ofr_qty', 'bid_type', 'ofr_type')
            if any(filled(head.get(k)) for k in legs) and any(head.get(k) != row.get(k) for k in legs):
                result.append(head)
                row['_source'] = '同一报价的末句更新'
                # 末句只改一侧，同句原始盘口未动的另一侧仍可展示。绝不补到已改价的一侧。
                for side, opposite in (('bid', 'ofr'), ('ofr', 'bid')):
                    if (not filled(row.get(side)) and not filled(row.get(side + '_qty'))
                            and filled(row.get(opposite)) and filled(head.get(side))):
                        for k in (side, side + '_type', side + '_qty'):
                            row[k] = head.get(k)
                        break
        if row['intent'] == '行情' and row.get('quote_id') and row['quote_id'] == event.get('sale_quote_id'):
            row.update(intent='询价', _source='对手按成交价报卖，原始盘口单独保留' if before else '对手按成交价报卖')
        if row['intent'] == '成交':
            iid = row.get('linked_inquiry')
            row['own_qty'] = None
            if iid in targets:
                inquiry = _inquiry_snapshot(iid, targets[iid])
                if bond_match(inquiry, row):
                    for k in ('own_price', 'own_price_type', 'own_qty', 'bid', 'bid_type', 'bid_qty',
                              'ofr', 'ofr_type', 'ofr_qty', 'own_account', 'counter_account'):
                        if not filled(row.get(k)):
                            row[k] = inquiry.get(k)
            if row.get('state') in ('撤回', '已撤销'):
                row['intent'] = '撤回'
        result.append(row)
    reported = event.get('reported_deal') or {}
    if not reported.get('deal_id') and reported.get('yield_pct') is not None:
        result.append(dict(intent='成交', price=reported['yield_pct'], form='收益率', side=reported.get('our_direction'),
                           code=reported.get('bond_code'), name=reported.get('bond_name'),
                           _source='本轮明示成交价，其他要素待核，未生成成交编号'))
    if event.get('pending_account'):
        scope = {'category': '按品种分配', 'remainder': '余量分配'}.get(event.get('pending_account_scope'), '本方户名')
        result.append(dict(intent='补充', own_account=event['pending_account'],
                           _source=f'本轮明示{scope}，归属待核，未回填询价或成交'))
    emitted_deal_ids = {str(r.get('deal_id')) for r in result if r.get('intent') == '成交' and r.get('deal_id')}
    for rc in event.get('receipt_confirmations') or ():
        if not isinstance(rc, dict) or rc.get('counts_as_deal') is not False:
            continue
        if rc.get('status') not in (None, '', 'confirmed'):
            continue
        did = str(rc.get('original_deal_id') or rc.get('deal_id') or '')
        if not did or did in emitted_deal_ids:
            continue
        rf = rc.get('fields') if isinstance(rc.get('fields'), dict) else {}
        rf_form = rf.get('price_form') or ''
        if rf_form == '全价' and filled(rf.get('full_price')):
            rc_price, rc_form = format_business_price(rf['full_price']), '全价'
        elif rf_form == '净价' and filled(rf.get('net_price')):
            rc_price, rc_form = format_business_price(rf['net_price']), '净价'
        elif filled(rf.get('yield_pct')):
            rc_price, rc_form = format_business_price(rf['yield_pct']), '收益率'
        elif filled(rf.get('net_price')):
            rc_price, rc_form = format_business_price(rf['net_price']), '净价'
        elif filled(rf.get('full_price')):
            rc_price, rc_form = format_business_price(rf['full_price']), '全价'
        else:
            rc_price, rc_form = None, rf_form or None
        is_rev_conf = rc.get('receipt_kind') == 'revision_confirmed'
        iid = rc.get('inquiry_id') or ''
        rc_row = {
            'intent': '成交',
            'code': code_market(rf.get('bond_code'), rf.get('market')),
            'name': rf.get('bond_name') or '',
            'risk': '',
            'source': [],
            'side': (rf.get('our_direction') or '').lower(),
            'price': rc_price,
            'form': rc_form,
            'deal_qty': rf.get('volume_wan'),
            'own_qty': None,
            'counter': rf.get('counterparty_name') or rf.get('seller_raw') or rf.get('buyer_raw') or '',
            'own_account': rf.get('our_account_raw') or '',
            'counter_account': rf.get('counterparty_account_raw') or '',
            'settle': rf.get('settlement_raw') or rf.get('clearing_time') or '',
            'deal_id': did,
            'deal_version': rc.get('version', 1),
            'linked_inquiry': iid,
            'state': '已确认(confirmed)',
            'event': '确认修订回执(只读)' if is_rev_conf else '重复回执(只读)',
            'counts_as_deal': False,
            'counted_in_deals': '否',
            '_source': '确认修订回执，沿用原成交号，只读不重复核量' if is_rev_conf else '已确认重复回执，沿用原成交号，只读不重复核量',
        }
        if iid in targets:
            inq = _inquiry_snapshot(iid, targets[iid])
            if bond_match(inq, rc_row):
                for k in ('own_account', 'counter_account'):
                    if not filled(rc_row.get(k)) and filled(inq.get(k)):
                        rc_row[k] = inq.get(k)
        result.append(rc_row)
        emitted_deal_ids.add(did)
    if not result:
        # 定向追问或反馈可以引用已有询价。保留本句真实意图，不把快照当作新单。
        label = event.get('intent_label') or '无业务记录'
        for iid, fields in targets.items():
            result.append({**_inquiry_snapshot(iid, fields), 'intent': label, '_source': '本轮被引询价快照'})
        if not result:
            result.append({'intent': label})
    return result


def _checks(gold):
    excluded = set(gold.get('exclude_fields', []))
    wanted = set(gold.get('check_fields', FIELDS))
    if (wanted | excluded) - FIELDS.keys():
        raise ValueError('UNKNOWN_COMPARISON_FIELD')
    return [key for key in FIELDS if key in wanted and key not in excluded and filled(gold.get(key))]


def _equal(key, gold, actual):
    if key == 'deal_qty':
        return equivalent('own_qty', {'own_qty': gold[key]}, {'own_qty': actual.get(key)})
    return equivalent(key, gold, actual)


def pair_details(gold, actual):
    """一对一对齐，证券身份仅用于关联。保留每条实测及原标注的独立行号。"""
    checks = [_checks(g) for g in gold]

    def _cost(i, j):
        if not checks[i]:
            return 0
        g = gold[i]
        a = actual[j]
        same = bond_match(g, a)
        same_intent = 'intent' in checks[i] and bare(a.get('intent')) == bare(g.get('intent'))
        score = 10000 * same + 1200 * same_intent + 100 * sum(_equal(k, g, a) for k in checks[i])
        return -(score + max(1, 20 - abs(i - j)))

    unique, _, _ = pre_eliminate_unique_bonds(gold, actual, left_eligible=lambda i: bool(checks[i]))
    links = ordered_bond_pairs(gold, actual, _cost, unique)
    used = set()
    for i, g in enumerate(gold):
        j = links.get(i, len(actual))
        match = j < len(actual)
        a = actual[j] if match else {}
        if match:
            used.add(j)
        yield {
            'slot': i + 1, 'actual_slot': j + 1 if match else None, 'gold': g, 'actual': a,
            'fields': checks[i], 'bad': [k for k in checks[i] if not _equal(k, g, a)],
        }
    for j, a in enumerate(actual):
        if j not in used:
            yield {'slot': None, 'actual_slot': j + 1, 'gold': {}, 'actual': a, 'fields': [], 'bad': []}


def compare_messages(items, output, labels):
    """消息内任一已标字段不符即失败。缺标记正确，确认错误只剔除该字段，存疑继续核对。"""
    if not items or len(output) != len(items) or len({x['mid'] for x in items}) != len(items):
        raise ValueError('INCOMPLETE_OR_DUPLICATE_INPUT')
    totals = Counter()
    result = []
    for index, (item, label) in enumerate(zip(items, labels, strict=True), 1):
        if (label['index'], label['mid'], label['session']) != (index, item['mid'], item['session']):
            raise ValueError('GOLD_MESSAGE_IDENTITY')
        records = output[item['mid']]
        details = list(pair_details(label['gold'], records))
        bad = [k for k in FIELDS if any(k in d['bad'] for d in details)]
        checked = any(d['fields'] for d in details)
        excluded = any(g.get('exclude_fields') for g in label['gold'])
        # 仅当一条消息原有的所有核对字段均已证实错标，才整条退出分母。
        omitted = excluded and not checked
        totals.update(messages=1, counted=int(not omitted), excluded=int(omitted),
                      passed=int(not bad and not omitted), verified=int(checked), failed=int(bool(bad)),
                      unlabelled=int(not checked and not omitted), annotated=int(bool(label['gold'])))
        for d in details:
            totals.update(fields=len(d['fields']), different_fields=len(d['bad']),
                          graded_details=int(bool(d['fields'])), failed_details=int(bool(d['bad'])))
        row = {'index': index, 'records': records, 'details': details, 'bad': bad,
               'checked': checked, 'omitted': omitted}
        decision = adjudicate(label['gold'], records, direction=(
            item.get('direction') or item.get('payload', {}).get('message_direction')
        ), failed=bool(item.get('parse_failed')))
        if decision is not None:
            row['bank_review'] = decision
            passed = decision['status'] == 'passed'
            totals.update(bank_counted=1, bank_passed=int(passed), bank_failed=int(not passed))
        result.append(row)
    return result, totals
