"""资金三种测试视图共用的单轮业务投影，不写解析状态或 MQ 账本。"""
from __future__ import annotations

import json
from collections import defaultdict, deque
from decimal import Decimal, InvalidOperation

from huaxia.bond_identity import (
    bond_code_display,
    bond_code_parts,
    bond_name_key,
    bond_search_matches,
    bound_bond_entity,
    resolve_bond_identity,
)
from huaxia.context_collateral import cc_positions
from huaxia.context_engine import ContextError, _scope_date
from huaxia.es_sync_fuzzy import KNOWN_COMPOUND_MANAGER_PREFIXES, decompose_institution_name
from huaxia.guard import discount_to_ratio
from huaxia.money_brokers import broker_label_id
from huaxia.money_fields import MONEY_LABELS
from huaxia.persistence import inquiry_turn_status, merge_inquiry_results
from huaxia.repo_parser.business_view import build_repo_business_rows, fill_price_sides
from huaxia.repo_parser.collateral_binding import (
    UNRESOLVED, collateral_inquiry_id, collateral_warnings, is_collateral_action,
)
from huaxia.repo_parser.mq_format import _parse_collateral_eligibility
from huaxia.repo_parser.targets import money_effect_blocked, pending_amendment, source_quote_id
from huaxia.workflow_wire import validate_money_deal_changes


def _fields(record):
    return {**record, **(record.get('fields') or {})}


def _row(intent, fields):
    row = dict.fromkeys(MONEY_LABELS)
    direction = fields.get('funding_direction') or fields.get('our_direction')
    repo = fields.get('huaxia_repo_direction') or fields.get('repo_direction')
    direction = direction or {'正回购': '借', '逆回购': '出'}.get(repo)
    repo = {'借': '正回购', '出': '逆回购'}.get(direction, repo)
    types = fields.get('collateral_types') or []
    names = '/'.join(str(v) for v in types if v) if isinstance(types, list) else str(types)
    hints = (names, fields.get('rating_requirement_raw'), fields.get('other_requirements_raw'))
    row.update(
        intent=intent, our_direction=direction, repo_direction=repo,
        tenor=fields.get('tenor') or ','.join(fields.get('tenor_options') or []),
        our_account=fields.get('our_account_raw') or fields.get('our_account'),
        counter_account=fields.get('counterparty_account_raw') or fields.get('counter_account'),
        settle=fields.get('settlement_speed'),
        collateral=fields.get('collateral_summary') or ' '.join(dict.fromkeys(v for v in hints if v)),
    )
    return row


def _check_accounts(rows, message, es, *, allocated_slot=None):
    """只保留结构化的账户字段。机构、管理人、聊天昵称不能替代账户。"""
    contacts = {str(message.get(k) or '').strip() for k in (
        'our_trader_name', 'sender_name', 'counterparty_name', 'our_party', 'counterparty',
    )}
    for row in rows:
        for key, slot in (('our_account', 'our_account'), ('counter_account', 'counterparty_account')):
            value = str(row.get(key) or '').strip()
            if not value:
                continue
            binding = (es.get('slots') or {}).get(slot) or es.get(slot + '_entity') or {}
            if (slot == 'our_account' and isinstance(binding, dict) and binding.get('entity_type') == 'plan'
                    and binding.get('match_status') != 'ambiguous'
                    and not binding.get('review_required')
                    and value in (binding.get('short_name'), binding.get('full_name'))):
                continue
            if (value in contacts or broker_label_id(value)
                    or value in ('我方', '本方', '对方', '对手', '本方户', '对方户', '交易员', '管理人', '机构',
                                 '银行', '理财', '证券', '资管', '基金', '信托', '保险')
                    or (slot != allocated_slot and (
                        value in KNOWN_COMPOUND_MANAGER_PREFIXES
                        or (decompose_institution_name(value)['license']
                            and not value.endswith(('投资基金', '债券基金', '货币基金', '混合基金', '指数基金')))))):
                row[key] = None
    return rows


def _remember_prices(row, item, state, message, memory, updates, *, cancelled=False):
    """按询价保存只有证据的一侧价量。历史只补展示列，不参与询价和成交条件。"""
    if memory is None:
        return
    day = state.get('business_date')
    if not day and isinstance(message.get('message_time'), str):
        try:
            day = _scope_date(message)
        except ContextError:
            return
    scope = [message.get(k) or state.get(k) for k in ('source_account_id', 'conversation_id')]
    if not day or not all(scope):
        return
    key = json.dumps([*scope, day, item['inquiry_id']], ensure_ascii=False)
    previous = memory.get(key) or {}
    if previous.get('version', 0) > item['version']:
        return
    fields = _fields(item)
    direction, tenor = fields.get('funding_direction'), fields.get('tenor')
    if cancelled or item.get('status') in ('withdrawn', 'cancelled') or direction not in ('借', '出') or not tenor:
        updates[key] = None
        return
    terms = [item.get('created_message_id'), direction, tenor]
    if previous.get('terms') != terms:
        previous = {}
    snapshot = {'terms': terms, 'version': item['version']}
    for suffix in ('rate', 'amount'):
        own, peer = 'our_' + suffix, 'counter_' + suffix
        # 现值已清空或没有可用证据时，不复活旧值，也不把成交价量算作新的双方报价。
        if row[own] is None and row[peer] is None:
            continue
        for column in (own, peer):
            if row[column] is None:
                row[column] = previous.get(column)
            if row[column] is not None:
                snapshot[column] = row[column]
    updates[key] = snapshot


def _discount(bond):
    value = bond.get('discount_ratio')
    try:
        if value is None and bond.get('discount_raw') not in ('', None):
            value = discount_to_ratio(bond['discount_raw'])
        ratio = Decimal(str(value))
        if ratio.is_finite() and 0 <= ratio <= 1:
            return float(ratio * 100)
    except (InvalidOperation, ValueError):
        pass
    return None


def _combined(hit):
    if not isinstance(hit, dict):
        return None
    code = hit.get('code') or hit.get('bond_code') or hit.get('entity_code')
    market = str(hit.get('market') or '').strip().lstrip('.').upper()
    if market and bond_code_parts(code, market)[1] != market:
        return None
    return {**hit, 'code': bond_code_display(code, market)}


class _BondSearch:
    """仅当尚未做过本轮逐券匹配时才查询；合并同一轮的重复提及。"""

    def __init__(self, service):
        self.service = service
        self.cache = {}

    def fuzzy_match(self, request):
        key = request['text']
        if key not in self.cache:
            # EsFuzzyService.fuzzy_match_cached(payload: dict, *, respect_circuit_breaker=True) 只收单个请求字典；
            # 只暴露 fuzzy_match(dict) 的检索后端走兜底。
            payload = dict(request)
            cached_fn = getattr(self.service, 'fuzzy_match_cached', None)
            if callable(cached_fn):
                resp = cached_fn(payload, respect_circuit_breaker=True)
            else:
                resp = self.service.fuzzy_match(payload)
            answers = bond_search_matches(resp)
            self.cache[key] = {'matches': [item for hit in answers if (item := _combined(hit)) is not None]}
        return self.cache[key]


def _bond_key(bond):
    code = bond_code_display(bond.get('bond_code'), bond.get('market'))
    return code or bond_name_key(bond.get('bond_name_raw') or bond.get('bond_name'))


def collateral_turn_records(result, mid):
    # message_items 是本次证据；collateral_results 可能是合并了多轮的整张券单。
    items = [c for c in result.get('message_items') or []
             if c.get('kind') in ('COLLATERAL_REQUEST', 'BOND_LIST', 'COLLATERAL_RESULT')]
    records = []
    for index, c in enumerate(result.get('collateral_results') or [], 1):
        sources = c.get('source_message_ids') or []
        last = c.get('source_message_id') or (sources[-1] if sources else None)
        if not last or last == mid:
            records.append({**c, '_ref': c.get('record_id') or f'collateral-{index}'})
    if not items:
        return records
    if not any(c.get('bond_items') or c.get('issues') for c in items):
        return records or items
    # 券单快照按建单顺序保存，本轮回复可以乱序或只列其中一只。
    # 不以逐行位置关联，无法唯一定位时宁可保留回复自身的字段。
    answer = []
    for item in items:
        if UNRESOLVED in (item.get('issues') or []):
            # 归属待核不能再凭部分券码把本轮事实挂回任意一张整单。
            ref = next((c['_ref'] for c in records if {**item, '_ref': c['_ref']} == c), None)
            answer.append({**item, '_ref': ref})
            continue
        keys = {_bond_key(b) for b in item.get('bond_items') or []} - {''}
        rid = item.get('record_id')
        matches = [c for c in records if (c.get('record_id') == rid if rid else
                   bool(keys) and keys <= {_bond_key(b) for b in c.get('bond_items') or []})]
        if len(matches) == 1:
            parent = matches[0]
            # 风险编号属于整张券单。重复持仓的局部回复还要核对面额、数量等行标识。
            positions = defaultdict(deque)
            for n, bond in enumerate(parent.get('bond_items') or [], 1):
                positions[_bond_key(bond)].append(n)
            complete = item.get('bond_items') == parent.get('bond_items')
            indexes = []
            merged = []
            for bond in item.get('bond_items') or []:
                candidates = positions[_bond_key(bond)]
                index = candidates.popleft() if candidates and (complete or len(candidates) == 1) else None
                if index is None:
                    possible = cc_positions(parent.get('bond_items') or [], bond)
                    if len(possible) == 1 and possible[0] + 1 not in indexes:
                        index = possible[0] + 1
                    elif len(possible) > 1:
                        bond = {**bond, 'issues': [*(bond.get('issues') or []), 'COLLATERAL_BOND_AMBIGUOUS']}
                indexes.append(index)
                old = parent['bond_items'][index - 1] if index else {}
                merged.append({**old, **{k: v for k, v in bond.items() if v not in ('', None)},
                               'issues': [*(old.get('issues') or []), *(bond.get('issues') or [])]})
            item = {**parent, **{k: v for k, v in item.items() if v not in ('', None)}, '_indexes': indexes,
                    'bond_items': merged, 'issues': [*(parent.get('issues') or []), *(item.get('issues') or [])]}
        answer.append(item)
    return answer


def _link(links, record, *, inquiry_id=None):
    """与宽表同一次投影记录主键，不增加 Excel 字段，也不根据期限、价量或行序猜测归属。"""
    if links is not None:
        links.append({
            'inquiry_id': inquiry_id or record.get('inquiry_id') or '',
            'quote_id': record.get('quote_id') or '',
            'deal_id': record.get('deal_id') or '',
            'collateral_id': record.get('record_id') or record.get('collateral_id') or '',
        })


def displayed_bond(col, bond, message):
    """归属待核的完整原表或明示单券折扣仍可供查阅，返回展示副本，不改业务资格。"""
    issues = col.get('issues') or []
    if (UNRESOLVED not in issues
            or message.get('source_text_complete') is False
            or col.get('source_text_complete') is False
            or any(code in issues for code in ('COLLATERAL_CONCLUSION_CONFLICT', 'SOURCE_TEXT_INCOMPLETE', 'IMAGE_ORIGINAL_MISSING'))):
        return bond
    table = col.get('table') or {}
    if table.get('issues'):
        return bond
    if (table.get('status_column') and (table.get('header') or table.get('headerless'))
            and bond.get('reported_eligibility') in ('通过', '不通过')):
        return {**bond, 'eligibility': bond['reported_eligibility'],
                'discount_raw': bond.get('reported_discount_raw'),
                'discount_ratio': bond.get('reported_discount_ratio')}
    if (not bond.get('reported_eligibility')
            and (bond.get('reported_discount_raw') or bond.get('reported_discount_ratio') is not None)):
        return {**bond,
                'discount_raw': bond.get('reported_discount_raw'),
                'discount_ratio': bond.get('reported_discount_ratio')}
    return bond


def _collateral_rows(message, result, es, service, inquiries, links=None):
    lookup = {k: _combined(v) for k, v in (es.get('bond_lookup') or {}).items()}
    resolver = _BondSearch(service) if hasattr(service, 'fuzzy_match') or callable(
        getattr(type(service), 'fuzzy_match_cached', None)) else service
    records = collateral_turn_records(result, message.get('message_id'))
    state = result.get('state') or {}
    for i, col in enumerate(records, 1):
        # 仅供本轮展示的问句保留明示券码和名称，不挂询价、不生成结论。
        observation = col.get('request_kind') == 'consultation' and col.get('evidence_text') and not col.get('record_id')
        diagnostic = col.get('diagnostic_only') and 'SOURCE_TEXT_INCOMPLETE' in (col.get('issues') or [])
        if not observation and not diagnostic and not is_collateral_action(col, message):
            continue
        target = collateral_inquiry_id(message, state, result, col)
        linked = inquiries.get(target)
        context = _fields(linked) if linked else {}
        data = {**context, **{k: v for k, v in _fields(col).items() if v not in (None, '')}}
        borrower, lender = data.get('borrower_account_raw'), data.get('lender_account_raw')
        seen_line_keys = set()
        for j, raw_bond in enumerate(col.get('bond_items') or [{}], 1):
            bond = displayed_bond(col, raw_bond, message)
            eligible = None if observation or diagnostic else _parse_collateral_eligibility(bond.get('eligibility'))
            discount = None if observation or diagnostic else _discount(bond)
            verify = (eligible is not None or discount is not None or col.get('kind') == 'COLLATERAL_RESULT'
                      or '验券' in str(col.get('evidence_text') or message.get('raw_text') or ''))
            row = _row('验券' if verify else '对券', data)
            if row['our_direction'] in ('借', '出'):
                mine, peer = (borrower, lender) if row['our_direction'] == '借' else (lender, borrower)
                row['our_account'] = row['our_account'] or mine
                row['counter_account'] = row['counter_account'] or peer
            code = str(bond.get('bond_code') or '').strip()
            market = str(bond.get('market') or '').strip()
            name = str(bond.get('bond_name_raw') or bond.get('bond_name') or '').strip()
            ambiguous = any('COLLATERAL_BOND_AMBIGUOUS' in (source.get('issues') or []) for source in (col, bond))
            entity = None if ambiguous else bound_bond_entity(
                {**bond, 'es_entity': _combined(bond.get('es_entity'))}, lookup)
            ref = col.get('_ref') or col.get('record_id') or f'collateral-{i}'
            position = col['_indexes'][j - 1] if col.get('_indexes') else j
            risks = collateral_warnings(col, bond, message, es.get('risk_flags') or [], f'{ref}#{position}')
            if diagnostic and bond.get('eligibility') in ('通过', '不通过'):
                risks.append('原文报告“' + bond['eligibility'] + '”，未核验')
            if not entity and not ambiguous and 'bond_lookup' not in es and resolver:
                warnings = []
                entity, warning = resolve_bond_identity(resolver, code, market, name, warnings=warnings)
                risks.extend(w['reason'] for w in warnings if w['reason'] not in risks)
                if warning and warning.get('reason') and warning['reason'] not in risks:
                    risks.append(warning['reason'])
            if risks:
                row['_risk'] = ' / '.join(risks)
            disp_code = (entity or {}).get('code') or bond_code_display(code, market)
            disp_name = name or (entity or {}).get('short_name')
            ev_line = str(bond.get('evidence_text') or '').strip()
            dedupe_key = (ev_line, str(disp_code or '').upper(), bond_name_key(disp_name)) if (ev_line and (disp_code or disp_name)) else None
            if dedupe_key is not None:
                if dedupe_key in seen_line_keys:
                    continue
                seen_line_keys.add(dedupe_key)
            row.update(
                bond_code=disp_code,
                bond_name=disp_name,
                eligible={True: '通过', False: '不通过'}.get(eligible),
                discount=discount,
            )
            _link(links, {**col, 'inquiry_id': target})
            yield row


def _stored_rows(records, links=None):
    # 旧历史仅有业务明细时沿用其原值，不重算历史，也不将成交值重新分配给双方。
    upgraded = {r.get('inquiry_id') for r in records if r.get('intent_category') == '成交' and r.get('inquiry_id')}
    for item in records:
        intent = item.get('intent_category')
        if intent == '询价' and item.get('inquiry_id') in upgraded:
            continue
        if intent not in ('行情', '询价', '成交'):
            continue
        # 旧版业务快照没有独立发布标记，保持原展示口径。
        row = _row('询价' if intent == '行情' and not item.get('publication') else intent, item)
        if intent == '成交':
            if item.get('sub_intent') == '撤销成交':
                row['_risk'] = '已撤销成交'
            else:
                row.update(deal_rate=item.get('deal_rate_pct'), deal_amount=item.get('deal_amount_wan'))
        else:
            for name, key in (('rate_pct', 'rate'), ('amount_wan', 'amount')):
                own, peer = item.get('our_' + name), item.get('counter_' + name)
                # 老版会把同一询价的值同时写入双方，缺少来源时不能认定为双方都报过。
                if own != peer:
                    row['our_' + key], row['counter_' + key] = own, peer
        _link(links, item)
        yield row


def project_money_rows(message: dict, result: dict, *, es_resolved=None,
                       fuzzy_service=None, business_rows=None, price_memory: dict | None = None,
                       row_links: list[dict] | None = None) -> list[dict]:
    """合并本轮五类业务事实。可选价量快照由调用端按会话维护，独立于解析状态。"""
    if result.get('processing_status') in ('duplicate', 'security_blocked') or result.get('privacy_filtered'):
        return []
    mid = message.get('message_id') or result.get('message_id')
    analysis = result.get('message_analysis') or {}
    if analysis.get('observation_only'):
        # 展示层可以展示分户、重列和待核资料，不能给它们分配并不存在的业务编号。
        observed = []
        for fact in analysis.get('fact_rows') or []:
            fields = fact['fields']
            row = _row(fact['intent'], fields)
            side = 'our_' if message.get('message_direction') == 'sent' else 'counter_'
            row[side + 'amount'] = fields.get('amount_wan')
            source = next((q for q in (result.get('state') or {}).get('quotes', [])
                           if fact.get('rate_source') and q.get('quote_id') == fact['rate_source']), None)
            price_side = 'our_' if (source or message).get('message_direction') == 'sent' else 'counter_'
            row[price_side + 'rate'] = fields.get('rate_pct')
            if analysis.get('fact_warning'):
                row['_risk'] = analysis['fact_warning']
            _link(row_links, fact)
            observed.append(row)
        if analysis.get('fact_kind') == 'ALLOCATION_MIXED':
            for row in _collateral_rows(message, result, es_resolved or {}, fuzzy_service, {}, row_links):
                row['_risk'] = ' / '.join(filter(None, (analysis.get('fact_warning'), row.get('_risk'))))
                observed.append(row)
        if not observed and analysis.get('fact_warning'):
            _link(row_links, {})
            observed.append({**_row(None, {}), '_risk': analysis['fact_warning']})
        # 逐行发单对象是有总分校验的显式账户字段，可与管理人同名。
        slot = None
        if analysis.get('allocation'):
            slot = 'counterparty_account' if message.get('message_direction') == 'sent' else 'our_account'
        return _check_accounts(observed, message, es_resolved or {}, allocated_slot=slot)
    warning = analysis.get('target_warning')
    if warning:
        _link(row_links, {})
        return [{**_row('询价', {}), '_risk': warning}]
    if money_effect_blocked(result):
        return []
    es = es_resolved if es_resolved is not None else result.get('es_entity_recognitions') or {}
    if business_rows and not any(k in result for k in (
        'state', 'current_results', 'final_results', 'quote_results', 'deal_results', 'collateral_results',
    )):
        return _check_accounts(list(_stored_rows(business_rows, row_links)), message, es)
    state = result.get('state') or {}
    current = merge_inquiry_results(result.get('current_results'), result.get('final_results'))
    inquiries = merge_inquiry_results(state.get('inquiries'), current.values())
    quote_ids = {q.get('quote_id') for q in state.get('quotes') or []}
    ack = analysis.get('ack_resolution') or {}
    confirmed_change = (ack.get('inquiry_id') if ack.get('kind') == 'modification'
                        and ack.get('effect') == 'already_applied' else None)
    rows = []
    updates = {}
    for quote in result.get('quote_results') or []:
        fields = _fields(quote)
        row = _row('行情' if quote.get('publication') else '询价', fields)
        if quote.get('independent_offer'):
            row['independent_offer'] = True
        if fields.get('ticket_condition'):
            row['ticket_condition'] = dict(fields['ticket_condition'])
            row['ticket_label'] = fields.get('ticket_label')
        elif fields.get('min_ticket_wan') is not None:
            row['min_ticket_wan'] = fields['min_ticket_wan']
        if quote.get('status') in ('withdrawn', 'cancelled'):
            row['_risk'] = '已撤回报价'
        else:
            fill_price_sides(row, quote, state, message)
        if quote.get('review_status') == 'needs_clarification':
            row['_risk'] = '报价修改待确认'
        if any(i.get('code') == 'COLLATERAL_FOOTER_UNRESOLVED' and i.get('message_id') == mid
               for i in result.get('issues') or []):
            row['_risk'] = '对券附注缺少明确的券单信息，请核对'
        _link(row_links, quote)
        rows.append(row)

    deals = result.get('deal_results') or [
        d for d in state.get('deals') or [] if mid and (d.get('updated_message_id') or d.get('source_message_id')) == mid
    ]
    first_business = len(rows)
    if row_links is None and deals and len(inquiries) > 1:
        row_links = [{} for _ in rows]
    upgraded = set()
    for deal in deals:
        fields = _fields(deal)
        row = _row('成交', fields)
        iid = deal.get('inquiry_id')
        upgraded.add(iid)
        cancelled = deal.get('status') in ('withdrawn', 'cancelled')
        if cancelled:
            row['_risk'] = '已撤销成交'
        else:
            row.update(deal_rate=fields.get('rate_pct'), deal_amount=fields.get('amount_wan'))
            if iid in inquiries:
                fill_price_sides(row, inquiries[iid], state, message, deal=True)
        if iid in inquiries:
            _remember_prices(row, inquiries[iid], state, message, price_memory, updates, cancelled=cancelled)
        _link(row_links, deal)
        rows.append(row)

    for iid, item in inquiries.items():
        if iid in upgraded:
            continue
        touched = True if iid == confirmed_change else inquiry_turn_status(item, result, mid)
        if touched is False or (touched is None and (iid not in current or item.get('created_message_id'))):
            continue
        row = _row('询价', _fields(item))
        fill_price_sides(row, item, state, message)
        if item.get('inherited_price_invalid') or 'QUOTE_CONDITIONS_UNMET' in (item.get('issues') or []):
            row['_risk'] = '未满足原报价条件，利率需重新确认'
        elif pending_amendment(item, state):
            row['_risk'] = '询价修改待确认'
        else:
            _remember_prices(row, item, state, message, price_memory, updates)
        if item.get('status') == 'cancelled':
            row['_risk'] = '已撤销询价'
        # 询价的 quote_id 是修订登记号。只有确实采用过行情才关联其快照编号。
        origin = source_quote_id(item)
        _link(row_links, {**item, 'quote_id': origin if origin in quote_ids else ''})
        rows.append(row)
    if deals and len(inquiries) > 1 and row_links:
        # 一条内既有成交又有询价时保留询价原顺序，避免把后面的一笔移到首档。
        order = {iid: n for n, iid in enumerate(inquiries)}
        paired = list(zip(rows[first_business:], row_links[first_business:], strict=True))
        paired.sort(key=lambda pair: order.get(pair[1]['inquiry_id'], len(order)))
        rows[first_business:] = [row for row, _ in paired]
        row_links[first_business:] = [link for _, link in paired]
    rows.extend(_collateral_rows(message, result, es, fuzzy_service, inquiries, row_links))
    _check_accounts(rows, message, es)
    if price_memory is not None:
        for key, snapshot in updates.items():
            if snapshot is None:
                price_memory.pop(key, None)
            else:
                price_memory[key] = snapshot
    return rows


def validate_money_workflow_rows(result):
    """正式工作流缺少业务视图应拒绝该轮。无业务结果由节点显式返回空列表。"""
    keys = ('business_rows', 'money_rows', 'money_row_links')
    if not isinstance(result, dict) or any(
        not isinstance(result.get(key), list) or any(not isinstance(row, dict) for row in result[key])
        for key in keys
    ):
        raise RuntimeError('MONEY_WORKFLOW_ROWS_INVALID')
    if len(result['money_rows']) != len(result['money_row_links']):
        raise RuntimeError('MONEY_ROW_LINKS_MISMATCH')
    if (result.get('processing_status') in ('duplicate', 'security_blocked') or result.get('privacy_filtered')) and (
        result['money_rows'] or result['business_rows']
    ):
        raise RuntimeError('MONEY_WORKFLOW_ROWS_BLOCKED')
    validate_money_deal_changes(result, result.get('state'), result.get('message_id'))


def money_review_flags(message, result, resolved, initial=()):
    """归属和待核原因随本轮结果返回，接收端无需重新解读验券答复。"""
    flags = [*initial, *(resolved.get('risk_flags') or [])]
    for warning in resolved.get('es_warnings') or []:
        if not isinstance(warning, dict):
            continue
        code = str(warning.get('code') or 'ES_DEGRADED')
        flag = {'source': 'es_fuzzy', 'code': code,
                'reason': str(warning.get('reason') or warning.get('message') or code)}
        if flag not in flags:
            flags.append(flag)
    if result.get('processing_status') == 'needs_clarification' and not any(
            f.get('code') == 'BOND_IDENTITY_CONFLICT' for f in flags):
        flags.append({'source': 'repo-rules', 'code': 'NEEDS_CLARIFICATION',
                      'reason': '资金解析存在待核对项', 'target_ref': message['message_id']})
    for record in result.get('collateral_results') or []:
        if (record.get('source_message_id') == message['message_id'] and record.get('inquiry_id')
                and record.get('kind') == 'COLLATERAL_REQUEST' and record.get('request_kind', 'request') == 'request'
                and not record.get('reply_complete') and not record.get('issues')):
            flags.append({'source': 'repo-rules', 'code': 'COLLATERAL_REPLY_PENDING',
                          'reason': '已关联资金询价，待对方答复是否可押', 'target_ref': record.get('record_id')})
    return flags


def project_money_workflow_rows(message, result, *, es_resolved, fast_path, prior_review_flags=()):
    """在工作流中生成逐轮明细、同序主键和业务行。价量快照只随当前会话状态传递。"""
    state = result.get('state') or {}
    memory = state.get('money_price_memory') or {}
    links = []
    rows = project_money_rows(message, result, es_resolved=es_resolved, price_memory=memory, row_links=links)
    if memory:
        state['money_price_memory'] = memory
    else:
        state.pop('money_price_memory', None)
    prices = {}
    for row, link in zip(rows, links):
        if row.get('intent') not in ('询价', '成交', '行情'):
            continue
        for key in ('inquiry_id', 'deal_id', 'quote_id'):
            if link.get(key):
                prices[link[key]] = row
    result['review_flags'] = money_review_flags(message, result, es_resolved)
    for flag in prior_review_flags:
        if isinstance(flag, dict) and flag not in result['review_flags']:
            result['review_flags'].append(flag)
    result['business_rows'] = build_repo_business_rows(
        result, message=message, es_resolved=es_resolved, projected_prices=prices,
        parser_trace={'fast_path': fast_path, 'risk_flags': result['review_flags']},
    )
    result['money_rows'] = rows
    result['money_row_links'] = links
    validate_money_workflow_rows(result)
