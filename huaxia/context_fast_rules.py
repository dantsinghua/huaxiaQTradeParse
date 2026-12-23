"""Conservative, I/O-free event proposals; the reducer remains authoritative.

Only stdlib imports: this file can be embedded directly in a Dify Code node.
No inference from focus, message IDs, training examples or external state.
"""
import math as fast_math
import re as fast_re
import unicodedata as fast_unicode

if 'has_explicit_own_institution_evidence' not in globals():
    from huaxia.identity import (
        classify_institution_tier,
        extract_identity_profile,
        has_explicit_own_institution_evidence,
        is_external_lookalike,
    )


def _fast_strip_broker(raw):
    fn = globals().get('cg_strip_broker')
    if fn is None:
        from huaxia.context_guards import cg_strip_broker as fn
    return fn(raw)


_FAST_EXTERNAL_ORG_KW = ('信托', '财务公司', '金融租赁', '农商行', '城商行', '农信社', '消费金融', '投行')


def _fast_is_explicitly_external(name, profile=None):
    s = str(name or '').strip()
    if not s:
        return False
    profile = profile or extract_identity_profile()
    if classify_institution_tier(s, profile) >= 1:
        return False
    if is_external_lookalike(s, profile):
        return True
    for group in ('peer_wealth_managers', 'external_institution_keywords'):
        if any(tok and tok in s for tok in (profile.get(group) or ())):
            return True
    if any(tok in s for tok in _FAST_EXTERNAL_ORG_KW):
        return True
    return False


FAST_AMOUNT = r'(?:[0-9]+(?:\.[0-9]+)?\s*(?:kw|k|w|e|亿元|万元|亿|万|元)|[1-9][0-9]*)'
FAST_RATE = r'(?:[0-9]+\.[0-9]+\s*%?|[0-9]+\s*%)'
FAST_TENOR = r'(?:隔夜|O/N|(?<![A-Za-z])ON(?![A-Za-z])|[1-9][0-9]*\s*(?:个月|[dDmM天日月]))'


def fast_match(pattern, text):
    return fast_re.fullmatch(pattern, text, fast_re.I)


def fast_number(token, engine, rate=False):
    values = engine['_rates' if rate else '_amounts'](token if rate else '金额 ' + token)
    if len(values) != 1 or not fast_math.isfinite(values[0]):
        return None
    return values[0] if (values[0] >= 0 if rate else values[0] >= 1.0) else None


def fast_event(kind, fields, message, target=None):
    event = {'event_type': kind, 'fields': fields,
             'field_sources': {key: [message['message_id']] for key in fields}}
    if target is not None:
        event['target_id'] = target['inquiry_id']
    return event


def fast_can_update(target, message):
    if message['message_direction'] != 'received':
        return True
    sender = target.get('counterparty_sender_id')
    return sender in (None, message['sender_id']) and not (
        message.get('conversation_type') == 'group' and not sender)


def fast_target(prefix, inquiries, engine):
    active = [item for item in inquiries if item.get('status') != 'cancelled']
    prefix = prefix.strip().rstrip(',，:：').strip()
    if prefix in ('', '这笔', '上面这笔', '还是这笔'):
        return active[0] if len(active) == 1 else None
    ordinal = fast_match(r'第([0-9]+|[一二三四五六七八九十]+)笔\s*(' + FAST_TENOR + ')?', prefix)
    if ordinal:
        words = ['一', '二', '三', '四', '五', '六', '七', '八', '九', '十',
                 '十一', '十二', '十三', '十四', '十五', '十六']
        token = ordinal[1]
        number = int(token) if token.isascii() and token.isdigit() else words.index(token) + 1 if token in words else 0
        if 1 <= number <= len(inquiries):
            item = inquiries[number - 1]
            if ordinal[2] and item['fields'].get('tenor') != engine['_tenor'](ordinal[2]):
                return None
            return item if item.get('status') != 'cancelled' else None
        return None
    tenor = fast_match('(' + FAST_TENOR + r')(?:那笔|这笔)', prefix)
    if tenor:
        candidates = [item for item in active if item['fields'].get('tenor') == engine['_tenor'](tenor[1])]
    else:
        candidates = [item for item in active if prefix in
                      (item['fields'].get('our_account_raw'), item['fields'].get('counterparty_account_raw'))]
    return candidates[0] if len(candidates) == 1 else None


def fast_update(raw, message, state, engine):
    patterns = [
        ('amount_wan', r'(?:金额\s*)?(?:改成|改为|改到|更正为|更正成|减到|减至|合计|总计)\s*(' + FAST_AMOUNT + ')'),
        ('rate_pct', r'(?:利率|价格)\s*(?:改成|改为|改到|更正为|更正成|调到)\s*(' + FAST_RATE + ')'),
        ('tenor', r'期限\s*(?:改成|改为|改到|更正为|更正成)\s*(' + FAST_TENOR + ')'),
        ('rate_pct', r'(?:更正为|更正成)\s*(' + FAST_RATE + ')'),
        ('tenor', r'(?:更正为|更正成)\s*(' + FAST_TENOR + ')'),
        ('delta', r'(?:金额\s*)?(加|增加|减|减少)\s*(' + FAST_AMOUNT + ')'),
    ]
    for field, pattern in patterns:
        match = fast_match(r'(.*?)' + pattern, raw)
        if not match:
            continue
        target = fast_target(match[1], state['inquiries'], engine)
        if target is None or not fast_can_update(target, message):
            return None
        if field == 'delta':
            value = fast_number(match[3], engine)
            old = target['fields'].get('amount_wan')
            if value is None or isinstance(old, bool) or not isinstance(old, (float, int)) or not fast_math.isfinite(old) or old <= 0:
                return None
            if match[2] == '减少' and not engine['_amounts'](message['raw_text']):
                return None
            delta = -value if match[2] in ('减', '减少') else value
            if old + delta <= 0 or not fast_math.isfinite(old + delta):
                return None
            event = fast_event('update', {}, message, target)
            event['amount_delta_wan'] = delta
            event['source_message_ids'] = [message['message_id']]
            return [event]
        value = engine['_tenor'](match[2]) if field == 'tenor' else fast_number(match[2], engine, field == 'rate_pct')
        if value is None:
            return None
        # Do not propose a number the unchanged reducer cannot ground.
        if field == 'amount_wan' and value not in engine['_amounts'](message['raw_text']):
            return None
        return [fast_event('update', {field: value}, message, target)]
    return None


def fast_reply(raw, message, state, engine):
    # A bare integer percentage can be a collateral discount, not a repo rate.
    rate = fast_match(r'[0-9]+\.[0-9]+\s*%?', raw)
    tenor = fast_match('(' + FAST_TENOR + r')\s*吧?\s*~*', raw)
    if not rate and not tenor:
        return None
    target = fast_target('', state['inquiries'], engine)
    if target is None or not fast_can_update(target, message):
        return None
    field = 'rate_pct' if rate else 'tenor'
    if state.get('last_topic') == 'collateral':
        old_rate = target['fields'].get('rate_pct')
        if not rate or isinstance(old_rate, bool) or not isinstance(old_rate, (int, float)) or not fast_math.isfinite(old_rate):
            return None
    pending = state.get('pending_question') or {}
    # Typed values override a stale amount question; actual collateral/unknown
    # questions and references to another inquiry still require interpretation.
    if pending and (pending.get('question_field') not in (field, 'amount_wan') or
                    pending.get('target_id') not in (None, target['inquiry_id'])):
        return None
    value = fast_number(raw, engine, True) if rate else engine['_tenor'](tenor[1])
    if value is None:
        return None
    return [fast_event('update', {field: value}, message, target)]


def fast_bond_list(raw):
    lines = raw.splitlines()
    if len(lines) < 2:
        return False
    for line in lines:
        # Compact dated bond names only; quantities and free prose are not names.
        match = fast_match(r'[0-9]{6,9}[ \t]+([0-9]{2,4}[\u4e00-\u9fff]{1,20}[A-Za-z0-9-]{0,20}[0-9](?:\([\u4e00-\u9fffA-Za-z0-9-]{1,40}\))?)', line.strip())
        if not match or fast_re.search(r'借|出资|融入|融出|金额|利率|期限|更正|取消|合计|改为|改成|发给|收款|付款|[0-9](?:万|亿|元)', match[1]):
            return False
    return True


def fast_account(value):
    # Explicit account labels still cannot turn collateral classes into accounts.
    if not fast_match(r'[\w\u4e00-\u9fff()（）-]{2,80}', value):
        return False
    if fast_re.search(r'借|出|融入|融出|发|待定|未知|取消|或者|分别|不是', value):
        return False
    if fast_match(r'(?:(?:上清|中债|银行间)?(?:利率|信用)(?:债|券)?|.*(?:CD|存单|利率债|信用券)|AAA|AA\+?)', value):
        return False
    return bool(fast_re.search(r'户|产品|计划|基金|理财|[0-9一二三四五六七八九十]+号', value))


def fast_terms(raw, message, state, engine, *, receipt_base=None):
    labels = {'本方账户': 'our_account_raw', '对手账户': 'counterparty_account_raw',
              '方向': 'funding_direction', '金额': 'amount_wan', '期限': 'tenor', '利率': 'rate_pct'}
    fields = {}
    raw_dir = None
    for index, line in enumerate(raw.splitlines()):
        if index == 0 and fast_match(
                r'(?:资金|质押式回购|回购)?(?:成交(?:回报|确认单|确认书|回单|单|要素)|要素单|交易回单|确认单|回单|回执)',
                line.strip().rstrip('：:').strip('【】[]')):
            continue
        match = fast_match(r'([^:：]+)[:：]\s*(.+)', line.strip())
        if not match or match[1] not in labels or labels[match[1]] in fields:
            return None
        key, value = labels[match[1]], match[2].strip()
        if key.endswith('_raw'):
            if not fast_account(value):
                return None
        elif key == 'funding_direction':
            if value not in ('借', '出', '正回购', '逆回购'):
                return None
            raw_dir = value
        elif key == 'tenor':
            if not fast_match(FAST_TENOR, value):
                return None
            value = engine['_tenor'](value)
        else:
            if not fast_match(FAST_RATE if key == 'rate_pct' else FAST_AMOUNT, value):
                return None
            value = fast_number(value, engine, key == 'rate_pct')
        if value is None:
            return None
        fields[key] = value
    if not {'funding_direction', 'amount_wan', 'tenor', 'rate_pct', 'our_account_raw'} <= fields.keys():
        return None
    dir_subject = 'sender'
    if message.get('message_direction') == 'received':
        # 与主数据候选（workflow_candidates._query_spans → am_labeled_account_field）同口径：
        # 成对的本方/对手账户按发言人视角，账户与方向一起对调；只有对手账户是明确外部机构、
        # 本方账户有本方证据时，才是转发本方要素单。单侧本方账户须有本方证据，否则交给模型。
        profile = extract_identity_profile(message, state)
        raw_our = fields.get('our_account_raw')
        raw_cp = fields.get('counterparty_account_raw')
        our_tier = classify_institution_tier(raw_our, profile) if raw_our else 0
        cp_tier = classify_institution_tier(raw_cp, profile) if raw_cp else 0
        if raw_cp:
            relay = our_tier >= 1 and cp_tier == 0 and _fast_is_explicitly_external(raw_cp, profile)
            if relay:
                if not has_explicit_own_institution_evidence(raw, profile):
                    return None
                dir_subject = 'local'
            elif our_tier >= 1 and cp_tier >= 1:
                return None
            else:
                fields['our_account_raw'] = raw_cp
                fields['counterparty_account_raw'] = raw_our
        elif our_tier >= 1 and not _fast_is_explicitly_external(raw_our, profile):
            if not has_explicit_own_institution_evidence(raw, profile):
                return None
            dir_subject = 'local'
        else:
            return None
    resolved_dir = engine['_direction_from_source'](message, dir_subject) if raw_dir else None
    if resolved_dir is None:
        return None
    fields['funding_direction'] = resolved_dir
    # 连续制式回单各自匹配本组开始时的询价，不让前一张刚开的询价成为下一张的候选。
    pool = state['inquiries'] if receipt_base is None else receipt_base
    active = [i for i in pool if i['status'] != 'cancelled']
    candidates = [i for i in active if all(i['fields'].get(k) in (None, fields[k]) for k in
                  ('our_account_raw', 'tenor', 'funding_direction'))]
    if not active or (receipt_base is not None and not candidates and fields.get('counterparty_account_raw')):
        ev = fast_event('open', fields, message)
        if dir_subject != 'sender':
            ev['direction_subject'] = dir_subject
        return [ev]
    if len(candidates) != 1:
        return None
    target = candidates[0]
    if receipt_base is not None:
        # 一笔原询价只能被本组核对一次，回单也不授权改写已有的金额或利率。
        saved = next((i for i in state['inquiries'] if i['inquiry_id'] == target['inquiry_id']), None)
        if (saved is None or saved.get('version') != target.get('version')
                or saved.get('updated_message_id') != target.get('updated_message_id')
                or any(target['fields'].get(k) not in (None, fields[k]) for k in ('amount_wan', 'rate_pct'))):
            return None
    if not fast_can_update(target, message):
        return None
    if len(active) > 1 and target['fields'].get('our_account_raw') != fields['our_account_raw']:
        return None
    if target['fields'].get('counterparty_account_raw') and fields.get('counterparty_account_raw') not in (None, target['fields']['counterparty_account_raw']):
        return None
    ev = fast_event('update', {k: v for k, v in fields.items() if target['fields'].get(k) != v}, message, target)
    if dir_subject != 'sender':
        ev['direction_subject'] = dir_subject
    return [ev]


def fast_market_move(raw, message, state, engine):
    """M2/P3: "7d涨1.52" re-prices the sender's own latest quote of that tenor; it is a quote, not an amendment."""
    move = fast_match(r'(' + FAST_TENOR + r')?\s*(?:涨|降|跌)(?:到|至)?\s*(' + FAST_RATE + r')', raw)
    if not move:
        return None
    tenor = engine['_tenor'](move[1]) if move[1] else None
    candidates = [q for q in state.get('quotes', []) if isinstance(q, dict)
                  and q.get('status') not in ('withdrawn', 'cancelled') and not q.get('superseded_by_quote_id')
                  and q.get('sender_id') == message.get('sender_id')
                  and q.get('message_direction') == message.get('message_direction')
                  and q.get('fields', {}).get('funding_direction') in ('借', '出')
                  and (tenor is None or q.get('fields', {}).get('tenor') == tenor)]
    rate = fast_number(move[2], engine, True)
    if not candidates or rate is None:
        return None
    base = candidates[-1]['fields']
    return [fast_event('quote', {'funding_direction': base['funding_direction'], 'tenor': tenor or base.get('tenor'),
                                 'rate_pct': rate}, message)]


def context_fast_events(message, state, engine, *, receipt_base=None):
    """Return grounded event candidates or None to defer the whole message.

    Caller supplies validated message/state and the context_engine function dict.
    Never applies events, mutates inputs, sends messages or executes trades.
    """
    if message.get('content_type', 'text') != 'text' or message.get('source_text_complete') is False:
        return None
    if message.get('message_direction') not in ('sent', 'received'):
        return None
    original = message.get('raw_text')
    inquiries = state.get('inquiries')
    if not isinstance(original, str) or len(original) > 4000 or not isinstance(inquiries, list) or len(inquiries) > 16:
        return None
    raw = fast_unicode.normalize('NFKC', original).strip().rstrip('。!').strip()
    if not raw:
        return None
    # 只处理同一会话唯一、尚未成交的明确撤询指令。拒绝条件、疑问和取消撤销。
    if (not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id',
                                         'target_ordinal', 'reply_snapshot'))
            and fast_match(r'(?:老板|麻烦|请|帮忙|那|先|我这边|今天|这笔|这单|上面这笔|这个|[，,\s]){0,12}'
                           r'(?:取消|撤单|撤了|作废|不用了|不要了|不借了|不出了|算了|撤回|withdraw)'
                           r'(?:这笔|这单|询价|了|吧|哈|啦|啊|谢谢|[，,\s])*', raw)):
        target = fast_target('', inquiries, engine)
        if (target and fast_can_update(target, message)
                and not any(x.get('inquiry_id') == target.get('inquiry_id') for x in state.get('deals') or [])):
            return [fast_event('cancel', {}, message, target)]
    if fast_match(r'(?:请)?对券(?:通过|通过了)?', raw):
        return [{'event_type': 'collateral'}]
    if fast_match(r'券清单\s*\n[0-9]{6,9}(?:\s*\n[0-9]{6,9})*', raw):
        return [{'event_type': 'collateral'}]
    if fast_bond_list(raw):
        return [{'event_type': 'collateral'}]
    if '\n' in raw:
        return fast_terms(original.strip(), message, state, engine, receipt_base=receipt_base)
    # Entire message must be a sender-side inventory broadcast (or broker-relayed own-institution broadcast), without accounts.
    stripped = _fast_strip_broker(raw)
    quote = fast_match(r'(?:([^\s,，:：]{1,32}?)\s*)?(借|出|正回购|逆回购)\s*(' + FAST_TENOR + r')\s+(' + FAST_AMOUNT + r')\s+(' + FAST_RATE + ')', stripped)
    if quote:
        lead = (quote[1] or '').strip()
        dir_subject = 'sender'
        if lead:
            profile = extract_identity_profile(message, state)
            org_aliases = set(profile.get('org_aliases') or ())
            if (message['message_direction'] == 'received'
                    and lead in org_aliases
                    and has_explicit_own_institution_evidence(lead, profile)):
                dir_subject = 'local'
            else:
                return None
        direction = engine['_direction_from_source'](message, dir_subject)
        amount = fast_number(quote[4], engine)
        rate = fast_number(quote[5], engine, True)
        if direction is None or amount is None or rate is None:
            return None
        ev = fast_event('quote', {'funding_direction': direction, 'tenor': engine['_tenor'](quote[3]),
                                  'amount_wan': amount, 'rate_pct': rate}, message)
        if dir_subject != 'sender':
            ev['direction_subject'] = dir_subject
        return [ev]
    return fast_market_move(raw, message, state, engine) or fast_reply(raw, message, state, engine) or fast_update(raw, message, state, engine)
