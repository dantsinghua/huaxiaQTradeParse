"""现券短称指代。只向解析前态提供本券的身份和参考收益率，不改变原消息和成交单。"""

from __future__ import annotations

import re

if 'load_spot_state' not in globals():
    from huaxia.spot_bond_context import (
        BANK_SHORT_ALIASES, GENERIC_BOND_STEMS, _build_bond_aliases, _business_date, _field_anchor_key, _party_conflict,
        _message_epoch_hours, _reply_deals, _upsert_bond_anchor, load_spot_state,
    )
    from huaxia.bond_identity import _search, _select, bond_code_parts, bond_name_conflict, bond_name_key
    from huaxia.spot_bond_parser import norm_spot_text, parse_deal_tickets, parse_single_volume, strip_broker_decor
    from huaxia.message_scope import message_scope


# 识别报价动作前的发券人短称。完整代码、多券列表、普通应答仍交原规则。
_SHORT = re.compile(
    r'^(?P<name>[\u4e00-\u9fff]{2,14}?)(?:\s*[,，:：]?\s*)'
    r'(?=(?:(?:退|让|改)到?|改成|到|报|加|减|再出|再收|再要|继续出|继续收|继续要|出|收|要|bid|ofr|offer)\s*\d'
    r'|\d+(?:\.\d+)?%?\s*(?:bid|ofr|offer|再出|再收|再要|出|收|要|给你|给我))',
    re.IGNORECASE,
)
_PRODUCT = re.compile(r'(?:永续债?|二级(?:资本)?债?|资本补充债|超短融|中票|短融|存单)$')
_GENERIC = re.compile(
    r'^(?:我|你|他|这|那|再|继续|还有|都|全部|两个|目前|今天|明天|先|对方|刚才|上面|前面|'
    r'买|卖|能|可以|不|帮|请|有|没有|还是|价格|量|金额|数量|估值|市场|净价|全价|收益率|'
    r'改|换|成交|给|票面|清算|交割|到期|行权|剩|最后|客户|账户|对手|利率|期限|报价)'
)


def short_reference(text):
    line = strip_broker_decor(norm_spot_text(text)).strip()
    if not line or '\n' in line or re.search(r'(?<!\d)\d{6,12}\.(?:IB|SH|SZ|BJ)\b', line, re.IGNORECASE):
        return ''
    match = _SHORT.match(line)
    if match:
        term = match['name']
    else:
        # 带明确品种时，方向也可能在数量之后。
        spaced = re.match(r'^([\u4e00-\u9fff]{3,16})\s+\d+\.\d+%?\s+\d', line)
        if not spaced or not _PRODUCT.search(spaced[1]):
            return ''
        term = spaced[1]
    if term in GENERIC_BOND_STEMS or _GENERIC.match(term):
        return ''
    return term


def _stem(value):
    name = re.sub(r'^(?:19|20)?\d{2}', '', bond_name_key(value))
    name = re.sub(r'永续债', '永续', name)
    name = re.sub(r'二级(?:资本)?债', '二级', name)
    for short, full in BANK_SHORT_ALIASES.items():
        if name.startswith(full) and len(full) > len(short):
            return short + name[len(full) :]
        if name.startswith('中国' + full) and len(full) > len(short):
            return short + name[len(full) + 2 :]
    return name


def _similarity(term, name):
    if not name or bond_name_conflict(term, name):
        return 0
    key, body = _stem(term), _stem(name)
    if key == body:
        return 3
    if key and body.startswith(key):
        return 2
    if term in _build_bond_aliases(name, None):
        return 1
    return 0


def _history_fields(state, day):
    def dated(fields, source_id, trade_day=None):
        source = (state.get('sources') or {}).get(source_id) or {}
        stamp = trade_day or (_business_date(source) if source.get('message_time') else state.get('business_date'))
        if stamp and day and stamp != day:
            return {k: fields.get(k) for k in ('bond_code', 'market', 'bond_name', 'symbol', 'security_id')}
        return fields

    for anchor in (state.get('bond_anchors') or {}).values():
        yield dated(anchor, anchor.get('updated_message_id'))
    for collection in ('deals', 'inquiries', 'quotes', 'market_quotes'):
        for rec in reversed(state.get(collection) or []):
            yield dated(rec.get('fields') or rec, rec.get('source_message_id') or rec.get('created_message_id'),
                        rec.get('trade_day'))


def _local_matches(term, fields):
    ranked = {}
    for row in fields:
        name = row.get('bond_name') or row.get('symbol')
        score = _similarity(term, name)
        if not score:
            continue
        code, market = bond_code_parts(row.get('bond_code') or row.get('security_id'), row.get('market'))
        key = (code, market, bond_name_key(name))
        if key not in ranked:
            ranked[key] = (score, {'bond_code': code, 'market': market, 'bond_name': name})
        data = ranked[key][1]
        for k in ('last_yield_pct', 'yield_pct', 'ofr_yield_pct', 'bid_yield_pct', 'counter_yield_pct'):
            if row.get(k) is not None and data.get('last_yield_pct') is None:
                data['last_yield_pct'] = row[k]
    best = max((v[0] for v in ranked.values()), default=0)
    rows = [v for rank, v in ranked.values() if rank == best]
    # 同券只有简称的历史片段与已有完整身份合并。不同期次仍留给原有多券归属规则。
    names = {bond_name_key(r['bond_name']) for r in rows if r['bond_code']}
    return [r for r in rows if r['bond_code'] or bond_name_key(r['bond_name']) not in names]


def _master_match(term, service):
    if service is None:
        return None, None
    candidates = []
    # 在节点内只选取本次传入并经主数据索引校验的候选，不在沙箱内访问 ES。
    for hit in service if isinstance(service, list) else _search(service, term):
        code, market = bond_code_parts(hit.get('code') or hit.get('bond_code'), hit.get('market'))
        name = hit.get('short_name') or hit.get('bond_name') or hit.get('name')
        if not re.fullmatch(r'\d{6,12}', code) or hit.get('entity_type', 'bond') != 'bond' or not name:
            continue
        if not any(
            _similarity(term, value) for value in (name, hit.get('full_name'), *(hit.get('aliases') or []))
        ):
            continue
        candidates.append({**hit, 'short_name': name, 'code': code + ('.' + market if market else '')})
    choice, flag = _select(candidates, '', term, '')
    if not choice:
        return None, None
    code, market = bond_code_parts(choice['code'])
    return {'bond_code': code, 'market': market, 'bond_name': choice['short_name']}, flag


def ticket_reference(term, messages, *, consecutive=False):
    """从已到达的正式成交单恢复参考价，不把其他订单或对手价量带入。"""
    deals = []
    for message in reversed(messages):
        text = message.get('raw_text') or ''
        found = parse_deal_tickets(text)[0] if text and not message.get('withdrawn') else []
        if consecutive and not found:
            break
        deals.extend(found)
    rows = _local_matches(term, deals)
    return rows[0] if len(rows) == 1 else None


_RETREAT_OFFER = re.compile(
    r'(?P<term>[^，,;；。\n]{0,48}?)\s*[,，:：]?\s*退(?:到|至)?\s*(?:\d{2,4}|\d{1,2}\.\d+%?)\s*[,，:：]?\s*'
    r'(?:再|继续)\s*出\s*(?P<amount>(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?\s*(?:kw?|ed?|w|千万|亿元?|万元?|元)?)\s*[。!~]*', re.I,
)


def _receipt_anchor(term, message, state, quoted):
    """只从明确成交取本券参考收益率。跨段只看同日同一对私聊参与人紧邻的连续对方回单。"""
    day = _business_date(message)
    now = _message_epoch_hours(message.get('message_time'))
    if now is None or day == '1970-01-01' or message.get('conversation_type') == 'group':
        return None
    rows = []
    for deal in _reply_deals(state, message) if quoted else state.get('deals', ()):
        source = (state.get('sources') or {}).get(deal.get('source_message_id')) or {}
        when = _message_epoch_hours(deal.get('trade_time') or source.get('message_time'))
        if (deal.get('status') in ('confirmed', 'matched') and when is not None and when <= now
                and (quoted or (deal.get('trade_day') or _business_date(source)) == day)):
            rows.append(deal['fields'])
    if not quoted and not state.get('seen_message_ids') and not rows:
        pair = ('our_trader_name', 'counterparty_name', 'counterparty_institution')
        trader, peer, institution = (str(message.get(k) or '').strip() for k in pair)
        if (trader == peer or message.get('sender_name') != trader
                or any(name in ('', '本方', '我方', '对方', '对手', '对手方', '匿名', '我方交易员', '对手方经纪商')
                       for name in (trader, peer))):
            return None
        previous = message.get('preceding_private_messages')
        if not isinstance(previous, list):
            return None
        for prior in reversed(previous[-6:]):
            if not isinstance(prior, dict) or prior.get('message_direction') != 'received' or prior.get('withdrawn'):
                break
            when = _message_epoch_hours(prior.get('message_time'))
            if (when is None or when > now or _business_date(prior) != day or prior.get('sender_name') != peer
                    or tuple(str(prior.get(k) or '').strip() for k in pair) != (trader, peer, institution)
                    or not prior.get('message_id') or prior.get('message_id') == message.get('message_id')):
                return None
            scoped, reason = message_scope(prior, 'spot')
            if reason:
                break
            tickets, tail = parse_deal_tickets(scoped.get('raw_text') or '', message_direction='received')
            if not tickets or tail.strip():
                break
            rows.extend(tickets)
            now = when
    code_token = re.search(r'(?<!\d)(\d{6,9})(?:\.(IB|SH|SZ|BJ))?(?![\dA-Za-z])', term, re.I)
    if code_token:
        rows = [f for f in rows if f.get('bond_code') == code_token[1]
                and (not code_token[2] or f.get('market') == code_token[2].upper())]
        term = (term[:code_token.start()] + term[code_token.end():]).strip(' ()')
    matches = [
        (f.get('bond_code'), f.get('market'), f.get('bond_name'), f.get('yield_pct'))
        for f in rows if not term or _similarity(term, f.get('bond_name'))
    ]
    if len(matches) != 1:
        return None
    code, market, name, rate = matches.pop()
    if (code or (name and len(name) >= 4)) and rate is not None:
        return {'bond_code': code, 'market': market, 'bond_name': name, 'last_yield_pct': rate}
    return None


def prepare_reference(message, previous, service=None, history=(), *, prior_ticket=None):
    """在现券引擎启动前解析短称。前态及解析器收到的原文都保持不变。"""
    line = strip_broker_decor(norm_spot_text(message.get('raw_text'))).strip()
    retreat = _RETREAT_OFFER.fullmatch(line) if message.get('message_direction') == 'sent' else None
    term = retreat['term'].strip() if retreat else short_reference(line)
    if not term and not retreat:
        return previous, None
    sid = message.get('conversation_id')
    state = previous or {}
    if _party_conflict(state, message) or state.get('conversation_id') not in (None, sid) or message.get('message_id') in state.get(
        'seen_message_ids', ()
    ):
        return previous, None
    quoted = any(message.get(k) for k in ('target_quote_id', 'reply_to_message_id', 'reply_reference', 'reply_snapshot', 'reply_context'))
    if retreat:
        result = load_spot_state(state, message)
        ref = _receipt_anchor(term, message, result, quoted)
        if not ref and not quoted and not short_reference(line) and result.get('focus_bond_info'):
            # 已转发的独立标的有自己的指代与承价规则。没有原成交时由该路径验证最近转发。
            return previous, None
        result['_retreat_offer'] = [message['message_id'], ref, parse_single_volume(retreat['amount'])]
        if ref:
            anchor = _upsert_bond_anchor(result, bond_code=ref['bond_code'], bond_name=ref['bond_name'], market=ref['market'])
            if term and term not in anchor['aliases']:
                anchor['aliases'].append(term)
        return result, None
    if quoted:
        return previous, None
    day = _business_date(message)
    rows = _local_matches(term, _history_fields(state, day))
    if not rows and history:
        older = [m for m in history if m.get('conversation_id') == sid]
        current = ticket_reference(term, [m for m in older if _business_date(m) == day])
        if current:
            prior_ticket = current
        elif not prior_ticket:
            prior_ticket = ticket_reference(term, older)
            if prior_ticket:
                prior_ticket.pop('last_yield_pct', None)
    if not rows and prior_ticket and _similarity(term, prior_ticket.get('bond_name')):
        rows = [prior_ticket]
    risk = None
    if not rows:
        # 只有足够具体的报价表达才能触发外部查券，避免把普通交易用语当作证券简称。
        if not _PRODUCT.search(term) and not re.search(
            r'退\s*\d|再[出要收]|继续[出收要]|bid|ofr|offer', message['raw_text'], re.IGNORECASE
        ):
            return previous, None
        hit, risk = _master_match(term, service)
        if not hit:
            # 全量库查不到点名的券，不能把再报价转挂到上一笔无关成交上。
            if not _PRODUCT.search(term) and not re.search(r'(?:再|继续)[出收要拿]', message['raw_text']):
                return previous, None
            hit = {'bond_code': None, 'market': None, 'bond_name': term}
        rows = [hit]
    result = load_spot_state(state, message)
    for row in rows:
        key = _field_anchor_key(result, row)
        if key is not None:
            anchor = result['bond_anchors'][key]
            if anchor.get('last_yield_pct') is None and row.get('last_yield_pct') is not None:
                anchor['last_yield_pct'] = row['last_yield_pct']
        else:
            anchor = _upsert_bond_anchor(result, **row)
        if term not in anchor['aliases']:
            anchor['aliases'].append(term)
    return result, risk


def add_reference_risk(result, risk):
    """仅把多候选提示附到本轮命中的明细，不影响后续对话。"""
    if not risk or result.get('processing_status') == 'security_blocked':
        return
    code = bond_code_parts(risk.get('selected_code'))[0]
    for key, field in (('current_results', 'inquiry_id'), ('quote_results', 'quote_id')):
        for item in result.get(key) or []:
            if item.get(field) and bond_code_parts((item.get('fields') or {}).get('bond_code'))[0] == code:
                entry = {**risk, 'target_ref': item[field]}
                if entry not in (result.get('issues') or []):
                    result.setdefault('issues', []).append(entry)
