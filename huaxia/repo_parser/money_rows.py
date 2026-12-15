"""资金三种测试视图共用的单轮业务投影，不写解析状态或 MQ 账本。"""
from __future__ import annotations

import json
from collections import defaultdict, deque
from decimal import Decimal, InvalidOperation

from huaxia.bond_identity import (
    bond_code_display,
    bond_code_parts,
    bond_name_key,
    bond_risk_text,
    bound_bond_entity,
    resolve_bond_identity,
)
from huaxia.context_engine import ContextError, _scope_date
from huaxia.es_sync_fuzzy import KNOWN_COMPOUND_MANAGER_PREFIXES, decompose_institution_name
from huaxia.guard import discount_to_ratio
from huaxia.money_brokers import broker_label_id
from huaxia.money_fields import MONEY_LABELS
from huaxia.persistence import inquiry_turn_status, merge_inquiry_results
from huaxia.repo_parser.collateral_binding import UNRESOLVED
from huaxia.repo_parser.mq_format import _parse_collateral_eligibility
from huaxia.repo_parser.targets import source_quote_id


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
        intent='询价' if intent == '行情' else intent, our_direction=direction, repo_direction=repo,
        tenor=fields.get('tenor') or ','.join(fields.get('tenor_options') or []),
        our_account=fields.get('our_account_raw') or fields.get('our_account'),
        counter_account=fields.get('counterparty_account_raw') or fields.get('counter_account'),
        settle=fields.get('settlement_speed'),
        collateral=fields.get('collateral_summary') or ' '.join(dict.fromkeys(v for v in hints if v)),
    )
    return row


def _check_accounts(rows, message, es):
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
            if (isinstance(binding, dict) and binding.get('entity_type') in ('product', 'plan')
                    and binding.get('match_status') != 'ambiguous'
                    and not binding.get('review_required')
                    and value in (binding.get('short_name'), binding.get('full_name'))):
                continue
            if (value in contacts or broker_label_id(value)
                    or value in ('我方', '本方', '对方', '对手', '本方户', '对方户', '交易员', '管理人', '机构',
                                 '银行', '理财', '证券', '资管', '基金', '信托', '保险')
                    or value in KNOWN_COMPOUND_MANAGER_PREFIXES
                    or (decompose_institution_name(value)['license']
                        and not value.endswith(('投资基金', '债券基金', '货币基金', '混合基金', '指数基金')))):
                row[key] = None
    return rows


def _source(proof, state, message):
    if proof.get('kind') == 'matched_quote' and proof.get('quote_id'):
        for quote in state.get('quotes') or []:
            if proof['quote_id'] in (quote.get('quote_id'), quote.get('business_quote_id')):
                if quote.get('message_direction'):
                    return quote['message_direction']
    for key in reversed(proof.get('message_ids') or []):
        if key == message.get('message_id'):
            return message.get('message_direction')
        source = (state.get('sources') or {}).get(key)
        if source:
            return source.get('message_direction')
    return None


def _prices(row, item, state, message, *, deal=False):
    """逐字段找原发言方。改价时只看同一询价的相反侧历史，不从成交金额回填两方。"""
    fields = _fields(item)
    for key, suffix in (('rate_pct', 'rate'), ('amount_wan', 'amount')):
        if fields.get(key) is None:
            continue
        proof = (item.get('field_sources') or {}).get(key)
        if proof:
            side = _source(proof, state, message)
        elif not deal and item.get('created_message_id') in (None, '', message.get('message_id')):
            side = item.get('message_direction') or message.get('message_direction')
        else:
            continue
        if side not in ('sent', 'received'):
            continue
        own, other = ('our_', 'counter_') if side == 'sent' else ('counter_', 'our_')
        row[own + suffix] = fields[key]
        for revision in reversed(item.get('history') or []):
            old = revision.get('fields') or {}
            if old.get(key) is None or any(
                old.get(k) and fields.get(k) and old[k] != fields[k] for k in ('tenor', 'funding_direction')
            ):
                break
            previous = (revision.get('field_sources') or {}).get(key) or {}
            source = _source(previous, state, message)
            if source in ('sent', 'received') and source != side:
                row[other + suffix] = old[key]
                break
    # 对面只承接部分数量时，原报价方报过的总量和利率仍是事实。
    # 只画在有证据的一侧，绝不把未达成的报价当作成交条件。
    ref = source_quote_id(item)
    if not ref:
        return
    quote = next((q for q in state.get('quotes') or [] if q.get('quote_id') == ref), None)
    if not quote or quote.get('source_text_complete') is False or quote.get('condition_evaluation_required'):
        return
    prior = quote.get('fields') or {}
    if any(not fields.get(k) or fields[k] != prior.get(k) for k in ('tenor', 'funding_direction')):
        return
    side = {'sent': 'our_', 'received': 'counter_'}.get(quote.get('message_direction'))
    if side:
        for key, suffix in (('rate_pct', 'rate'), ('amount_wan', 'amount')):
            if row[side + suffix] is None and prior.get(key) is not None:
                row[side + suffix] = prior[key]


def _remember_prices(row, item, state, message, memory, updates, *, cancelled=False):
    """内核只保留两版历史。展示层按询价保存最后有来源的双方价量，不回写工作流。"""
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
            answers = self.service.fuzzy_match(request).get('matches') or []
            self.cache[key] = {'matches': [_combined(hit) for hit in answers]}
        return self.cache[key]


def _bond_key(bond):
    code = bond_code_display(bond.get('bond_code'), bond.get('market'))
    return code or bond_name_key(bond.get('bond_name_raw') or bond.get('bond_name'))


def _collaterals(result, mid):
    # message_items 是本次证据；collateral_results 可能是合并了多轮的整张券单。
    items = [c for c in result.get('message_items') or []
             if c.get('kind') in ('COLLATERAL_REQUEST', 'BOND_LIST', 'COLLATERAL_RESULT')]
    records = []
    for index, c in enumerate(result.get('collateral_results') or [], 1):
        sources = c.get('source_message_ids') or []
        last = c.get('source_message_id') or (sources[-1] if sources else None)
        if not last or last == mid:
            records.append({**c, '_ref': c.get('record_id') or f'collateral-{index}'})
    if not any(c.get('bond_items') for c in items):
        return records or items
    # 券单快照按建单顺序保存，本轮回复可以乱序或只列其中一只。
    # 不以逐行位置关联，无法唯一定位时宁可保留回复自身的字段。
    owners = [(c, {_bond_key(b) for b in c.get('bond_items') or []}) for c in records]
    answer = []
    for item in items:
        keys = {_bond_key(b) for b in item.get('bond_items') or []} - {''}
        rid = item.get('record_id')
        matches = [c for c, seen in owners
                   if (c.get('record_id') == rid if rid else bool(keys) and keys <= seen)]
        if len(matches) == 1:
            parent = matches[0]
            # 风险编号属于整张券单。按原券码和出现次数把局部回复映射回原位置。
            positions = defaultdict(deque)
            for n, bond in enumerate(parent.get('bond_items') or [], 1):
                positions[_bond_key(bond)].append(n)
            indexes = []
            for bond in item.get('bond_items') or []:
                candidates = positions[_bond_key(bond)]
                indexes.append(candidates.popleft() if candidates else None)
            item = {**parent, **{k: v for k, v in item.items() if v not in ('', None)}, '_indexes': indexes}
        answer.append(item)
    return answer


def _collateral_rows(message, result, es, service, inquiries):
    lookup = {k: _combined(v) for k, v in (es.get('bond_lookup') or {}).items()}
    resolver = _BondSearch(service) if hasattr(service, 'fuzzy_match') else service
    for i, col in enumerate(_collaterals(result, message.get('message_id')), 1):
        linked = inquiries.get(col.get('inquiry_id'))
        context = _fields(linked) if linked else {}
        data = {**context, **{k: v for k, v in _fields(col).items() if v not in (None, '')}}
        if col.get('request_kind') in ('negation', 'future'):
            continue
        borrower, lender = data.get('borrower_account_raw'), data.get('lender_account_raw')
        for j, bond in enumerate(col.get('bond_items') or [{}], 1):
            eligible = _parse_collateral_eligibility(bond.get('eligibility'))
            discount = _discount(bond)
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
            entity = bound_bond_entity({**bond, 'es_entity': _combined(bond.get('es_entity'))}, lookup)
            ref = col.get('_ref') or col.get('record_id') or f'collateral-{i}'
            position = col['_indexes'][j - 1] if col.get('_indexes') else j
            risk = bond_risk_text(es.get('risk_flags') or [], f'{ref}#{position}')
            if UNRESOLVED in (col.get('issues') or []):
                risk = risk or '无法唯一确定所回复的券单，请核对'
            if not entity and 'bond_lookup' not in es and resolver:
                entity, warning = resolve_bond_identity(resolver, code, market, name)
                risk = risk or (warning or {}).get('reason')
            if risk:
                row['_risk'] = risk
            row.update(
                bond_code=(entity or {}).get('code') or bond_code_display(code, market),
                bond_name=name or (entity or {}).get('short_name'),
                eligible={True: '通过', False: '不通过'}.get(eligible),
                discount=discount,
            )
            yield row


def _stored_rows(records):
    # 旧历史仅有业务明细时沿用其原值，不重算历史，也不将成交值重新分配给双方。
    upgraded = {r.get('inquiry_id') for r in records if r.get('intent_category') == '成交' and r.get('inquiry_id')}
    for item in records:
        intent = item.get('intent_category')
        if intent == '询价' and item.get('inquiry_id') in upgraded:
            continue
        if intent not in ('行情', '询价', '成交'):
            continue
        row = _row(intent, item)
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
        yield row


def project_money_rows(message: dict, result: dict, *, es_resolved=None,
                       fuzzy_service=None, business_rows=None, price_memory: dict | None = None) -> list[dict]:
    """合并本轮五类业务事实。可选价量快照由调用端按会话维护，独立于解析状态。"""
    if result.get('processing_status') in ('duplicate', 'security_blocked') or result.get('privacy_filtered'):
        return []
    mid = message.get('message_id') or result.get('message_id')
    warning = (result.get('message_analysis') or {}).get('target_warning')
    if warning:
        return [{**_row('询价', {}), '_risk': warning}]
    es = es_resolved if es_resolved is not None else result.get('es_entity_recognitions') or {}
    if business_rows and not any(k in result for k in (
        'state', 'current_results', 'final_results', 'quote_results', 'deal_results', 'collateral_results',
    )):
        return _check_accounts(list(_stored_rows(business_rows)), message, es)
    state = result.get('state') or {}
    current = merge_inquiry_results(result.get('current_results'), result.get('final_results'))
    inquiries = merge_inquiry_results(state.get('inquiries'), current.values())
    rows = []
    updates = {}
    for quote in result.get('quote_results') or []:
        fields = _fields(quote)
        row = _row('行情', fields)
        _prices(row, quote, state, message)
        if quote.get('review_status') == 'needs_clarification':
            row['_risk'] = '报价修改待确认'
        rows.append(row)

    deals = result.get('deal_results') or [
        d for d in state.get('deals') or [] if mid and (d.get('updated_message_id') or d.get('source_message_id')) == mid
    ]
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
                _prices(row, inquiries[iid], state, message, deal=True)
        if iid in inquiries:
            _remember_prices(row, inquiries[iid], state, message, price_memory, updates, cancelled=cancelled)
        rows.append(row)

    for iid, item in inquiries.items():
        if iid in upgraded:
            continue
        touched = inquiry_turn_status(item, result, mid)
        if touched is False or (touched is None and (iid not in current or item.get('created_message_id'))):
            continue
        row = _row('询价', _fields(item))
        _prices(row, item, state, message)
        _remember_prices(row, item, state, message, price_memory, updates)
        if item.get('status') == 'cancelled':
            row['_risk'] = '已撤销询价'
        rows.append(row)
    rows.extend(_collateral_rows(message, result, es, fuzzy_service, inquiries))
    _check_accounts(rows, message, es)
    if price_memory is not None:
        for key, snapshot in updates.items():
            if snapshot is None:
                price_memory.pop(key, None)
            else:
                price_memory[key] = snapshot
    return rows
