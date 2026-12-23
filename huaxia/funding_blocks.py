"""资金清单的本轮事实。仅从原文取值，不把转述、分配或重列当成交。"""
import math
import re
from decimal import Decimal

if 'classify_institution_tier' not in globals() or 'has_explicit_own_institution_evidence' not in globals():
    from huaxia.identity import (
        classify_institution_tier,
        extract_identity_profile,
        has_explicit_own_institution_evidence,
        is_external_lookalike,
    )


_FB_NEGATED_DIR_RE = re.compile(
    r'(?:不(?:能|再|要|会|愿|想|做|用|可|敢|打算|准备)|没(?:法|办法|有办法|能力)|无法|别|无需|拒绝|禁止|暂不|先不|停止|取消)\s*'
    r'(?:正回购|逆回购|出借|借出|融入|融出|借|出|收)|'
    r'(?:出借|借出|融入|融出|借|出)\s*不(?:到|了|出去|去|成|下来|出来|动|行|着)|'
    r'(?:借不出|融不出|收不到|收不了)'
)
_FB_DIR_VERB_RE = re.compile(
    r'(?<!不)(?<!没)(?<!未)(?:借出|出借|融入|融出|正回购|逆回购|(?<!出)借(?!出|期)|'
    r'(?<!发)(?<!借)(?<!融)出(?=$|\s|给|隔夜|O/N|ON(?![A-Za-z])|资金|宽松|整量|存单|信用|利率|上清|中债|在账|在库|国股|地方|二级|社保|货币|早还|CD|\d))|'
    r'(?<![固增应净丰创])(?<!不)(?<!没)(?<!未)收(?=$|\s|资金|隔夜|O/N|ON(?![A-Za-z])|国股|信用|大?整量|\d(?!\d*号))',
    re.I,
)
_FB_GREETING_RE = re.compile(
    r'^(?:@[^\s]+\s*)+'
    r'|^(?:(?:[^\s]{1,20}(?:您好|你好|早安?|上午好|下午好|好)|早安?|您好|你好)\s+)'
)
_FB_RECIPIENT_PHRASE_RE = re.compile(r'(?:发给|转给|发到|给|对|向)\s*[^\s]+')
_FB_SUBJECT_PAUSE = re.compile(r'[,，][ \t]*(?:(?:今天|今日|明天|明日|上午|下午|现在|暂时|暂|再|先)[ \t]*)*$')


def _fb_is_explicit_external_subject(text, profile):
    s = str(text or '').strip('【】[]（）() ')
    if not s:
        return False
    if is_external_lookalike(s, profile):
        return True
    for peer in profile.get('peer_wealth_managers') or ():
        if peer and peer in s:
            return True
    if not has_explicit_own_institution_evidence(s, profile):
        for ext in profile.get('external_institution_keywords') or ():
            if ext and ext in s:
                return True
    return False


def _fb_dir_subject(seg, message, state=None):
    if message.get('message_direction') != 'received':
        return 'sender'
    text = str(seg or '')
    strip_broker = globals().get('cg_strip_broker')
    if strip_broker is None and not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
        from huaxia.context_guards import cg_strip_broker as strip_broker
    if callable(strip_broker):
        text = strip_broker(text)
    text = _FB_NEGATED_DIR_RE.sub(lambda m: ' ' * len(m.group(0)), text)
    m = _FB_DIR_VERB_RE.search(text)
    if not m:
        return 'sender'
    raw_lead = text[:m.start()]
    # 只允许紧邻的裸机构、产品主语跨一个停顿逗号。称呼、受事及上一笔话题不能跨句判向。
    clause = re.split(r'[，,；;。！!？?\n]+', raw_lead)[-1].strip()
    profile = extract_identity_profile(message, state)
    pause = _FB_SUBJECT_PAUSE.search(raw_lead)
    if pause:
        lead = re.split(r'[，,；;。！!？?\n]', raw_lead[:pause.start()])[-1].strip()
        lead = re.sub(r'^(?:我方|本方)\s*', '', lead).strip('【】[] ')
        if (not lead or re.search(r'@|给|发到|对|向|您好|你好|老师|老板|那笔|这笔', lead)
                or _fb_is_explicit_external_subject(lead, profile)):
            return 'sender'
        if (lead in (profile.get('org_aliases') or ()) or lead in (profile.get('own_account_names') or ())
                or re.fullmatch(r'[\w（）()—－-]{2,48}(?:号|期|户|计划|产品|理财)', lead)):
            return 'local' if has_explicit_own_institution_evidence(lead, profile) else 'sender'
        return 'sender'
    if not clause:
        return 'sender'
    prev = None
    while prev != clause:
        prev = clause
        clause = _FB_GREETING_RE.sub('', clause).strip()
    clause = _FB_RECIPIENT_PHRASE_RE.sub(' ', clause).strip()
    if not clause:
        return 'sender'
    tokens = clause.split()
    tail = tokens[-1] if tokens else clause
    if _fb_is_explicit_external_subject(tail, profile):
        return 'sender'
    if _fb_is_explicit_external_subject(clause, profile) and not has_explicit_own_institution_evidence(tail, profile):
        return 'sender'
    return 'local' if has_explicit_own_institution_evidence(clause, profile) else 'sender'


FB_TENOR = re.compile(r'隔夜|O/N|(?<![A-Z])ON(?![A-Z])|[1-9]\d*\s*(?:个月|天|日|月|[DM])', re.I)
FB_GRADE = re.compile(r'(?<![A-Z])(?:AAA|AA[+＋\-]?|A[+＋-])(?=$|[^A-Z])', re.I)
FB_ACCOUNT_TIME_PREFIX = re.compile(r'^(?:今天|今日|昨天|昨日|明天|明日|上午|下午)[:：，,\s]*')
FB_ACCOUNT = re.compile(r'^\s*([\w（）()—－-]{2,48}?)\s*(?=借出|出借|借|出|融入|融出)')
FB_PAYEE = re.compile(r'(?:发给|发到|发(?!行|票|布|单号)|给)\s*(?:账户|户名)?[：:]?\s*([^\s，,。；;：:]{2,60})')
if 'MONEY_UNIT_PATTERN' not in globals():
    from huaxia.amount_expression import AMOUNT_NUMBER_PATTERN, MONEY_UNIT_PATTERN, chinese_amount_view
FB_AMOUNT = re.compile(r'(?<![\d.])(' + AMOUNT_NUMBER_PATTERN + r')\s*' + MONEY_UNIT_PATTERN, re.I)
FB_ACTION = re.compile(r'撤销|取消|作废|修改|调整|改成|改为|更正|不借|不出|不再|另起|第[一二三四五六七八九十\d]+笔')
FB_BROADCAST = re.compile(r'行情|报价表|库存|供给|各位|全场|广播')
FB_PUBLICATION = re.compile(FB_BROADCAST.pattern + r'|今日|可出|散量|整量')
FB_OFFER_INTERRUPTED = re.compile(
    r'不行|没法|不出|不借|不收|不再出|不再借|等等|等下|稍等|先问|我问|等一下|'
    r'没了|不要|不了|不够|没有|不拿|不做|还没|已无|无量|出完|停报|撤回|撤单|取消|'
    r'下掉|暂缓|暂停|先停|先等|等回复|稍后|待确认')


def fb_fact(message, state, e, reason, rows=(), warning='', **facts):
    """保留本轮候选的字段来源。未落单的事实不能作为改价、成交、发报的凭证。"""
    out = e['apply_events'](message, state, [{'event_type': 'noop'}])
    if out['processing_status'] != 'ok':
        return out
    out['message_analysis'] = {
        'intent': 'OTHER', 'observation_only': True, 'fact_kind': reason,
        'fact_rows': list(rows), 'fact_warning': warning, **facts,
    }
    if 'allocation' in facts:
        out['allocation'] = facts['allocation']
    if warning:
        out['processing_status'] = 'needs_clarification'
        out['issues'].append({'message_id': message['message_id'], 'code': reason})
    return out


def fb_account(line, state, guard):
    line = FB_ACCOUNT_TIME_PREFIX.sub('', line)
    match = FB_ACCOUNT.match(line)
    if match and guard('cg_account_shape_ok')(match[1], state):
        return match[1]
    return None


def fb_valid_payee(transfer):
    if not transfer:
        return False
    name = transfer[1]
    return (name not in ('我方', '对方', '账户', '产品', '你们', '我们', '你', '我')
            and not FB_AMOUNT.fullmatch(name) and not FB_TENOR.fullmatch(name)
            and not re.fullmatch(r'[\d.]+(?:%|％|[.][a-zA-Z]+)?', name))


def fb_check_payment(message, state, e, guard, events):
    """报户时核对同一行的资金量。只补本轮明确给出的值，后附券表不参与。"""
    if len(events) != 1 or not isinstance(events[0], dict):
        return None
    event = events[0]
    fields = event.get('fields')
    if (event.get('event_type') != 'update' or not isinstance(fields, dict)
            or event.get('amount_delta_wan') is not None or event.get('clear_fields')):
        return None
    active = [i for i in state.get('inquiries', []) if i.get('status') != 'cancelled']
    target = next((i for i in active if i['inquiry_id'] == event.get('target_id')), None)
    if not target and not event.get('target_id') and len(active) == 1:
        target = active[0]
    if not target:
        return None
    original = target.get('fields') or {}
    slot = guard('cg_lender_slot')(original.get('funding_direction'))
    account = fields.get(slot)
    if not slot or not isinstance(account, str) or not account:
        return None
    instruction = re.compile(r'发(?:到|给)?\s*' + re.escape(account))
    raw = message['raw_text']
    lines = [line for line in raw.splitlines() if instruction.search(line)]
    # 发户动词和户名可分行，角色识别与指令复核须使用相同的空白边界。
    if not lines and instruction.search(re.sub(r'\s+', ' ', raw)):
        lines = [raw]
    if not lines:
        return None
    line = lines[0]
    if (len(lines) != 1 or message.get('source_text_complete') is False
            or guard('CG_NONASSERTIVE').search(line) or guard('CG_ACCOUNT_QUESTION').search(line)
            or re.search(r'不(?:要|用|能)?发|暂不|撤销|取消|不要了', line)):
        return fb_fact(message, state, e, 'PAYMENT_UNCLEAR', warning='发户指令尚未确认，请核对账户与金额')
    body = line.replace(account, ' ', 1)
    amounts = e['_amounts'](body)
    if original.get(slot) or target.get('status') != 'draft':
        return None
    if not amounts:
        if FB_AMOUNT.search(body):
            return fb_fact(message, state, e, 'PAYMENT_UNCLEAR', warning='发户金额不明确，请核对本笔资金量')
        return None
    if (len(amounts) != 1 or not e['_exact_money_terms'](body, amounts)
            or re.search(r'面额|押券|折算|追加|增量|减少|另发|分笔|剩余', body)):
        return fb_fact(message, state, e, 'PAYMENT_UNCLEAR', warning='发户金额不明确，请核对本笔资金量')
    if fields.get('amount_wan') == amounts[0]:
        return None
    drafts = [i for i in active if i.get('status') == 'draft' and not i.get('issues')
              and i['inquiry_id'] not in state.get('blocked_inquiries', {})]
    if (drafts != [target] or len(e['_amounts'](message['raw_text'])) != 1
            or fields.get('amount_wan') is not None):
        return fb_fact(message, state, e, 'PAYMENT_UNCLEAR', warning='发户金额或询价归属不唯一，请核对')
    fields['amount_wan'] = amounts[0]
    event.setdefault('field_sources', {})['amount_wan'] = [message['message_id']]
    return None


_FB_SPLIT_COUNT = re.compile(r'(?:拆(?:成|为)?|分成|分为)\s*([一二三四五六七八九两]|[1-9]\d?)\s*笔')
_FB_SPLIT_DENY = re.compile(r'(?:不|未|没|别|取消|暂缓|无需|拒绝).{0,5}(?:拆|分笔)|(?:拆分?|分笔).{0,4}(?:取消|作废|不行)|合为一笔|合成一笔')


def _fb_split_reference(message, state, targets, origin=None):
    """单笔拆分必须指向唯一父单，整组回执只能引用覆盖全组的原发户消息。"""
    if message.get('target_ordinal') is not None:
        return False
    named = message.get('target_quote_id')
    keys = [{i['inquiry_id'], i.get('business_quote_id')} - {None, ''} for i in targets]
    if named is not None and (not isinstance(named, str) or len(keys) != 1 or named not in keys[0]):
        return False
    if not any(message.get(k) is not None for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot')):
        return True
    check = globals().get('_reference_ids')
    if check is None:
        from huaxia.repo_parser.targets import _reference_ids as check
    ids, error = check(message, state)
    if error or not ids or len(ids) != len(keys) or not all(k.intersection(ids) for k in keys):
        return False
    ref = (message.get('reply_to_message_id') or (message.get('reply_reference') or {}).get('message_id')
           or (message.get('reply_snapshot') or {}).get('message_id'))
    return not origin or origin == ref


def _fb_split_count(message, state, parent, guard):
    """只承认当前单据的拆分指令或双方议定的笔数。负值表示有拆分线索但存在冲突。"""
    current = message['raw_text']
    count, proposed, agreed = 0, None, False
    actors = {message['message_direction']:message['sender_id']}
    for mid in [*state.get('seen_message_ids', [])[-10:], message['message_id']]:
        src = message if mid == message['message_id'] else state['sources'].get(mid) or {}
        if mid == parent.get('updated_message_id'):
            count, proposed, agreed = 0, None, False
            actors = {message['message_direction']:message['sender_id']}
        line = src.get('raw_text', '')
        if _FB_SPLIT_DENY.search(line) or (proposed and re.fullmatch(r'\s*(?:不行|不可以|算了|取消|撤销|不要了)[。！! ]*', line)):
            count, proposed, agreed = -1, None, False
            continue
        matches = _FB_SPLIT_COUNT.findall(line)
        if not matches and not (proposed and guard('cg_is_ack')(line)):
            # 委托、等待及其他有内容的消息会截断待确认提议。邀请对方考虑仍可回溯。
            if proposed and line.strip() and not guard('cg_is_invitation')(line):
                proposed = None
            continue
        side = src.get('message_direction')
        if (side not in ('sent', 'received') or not src.get('sender_id')
                or actors.setdefault(side, src['sender_id']) != src['sender_id']
                or src.get('source_text_complete') is False or src.get('ignored_reason') or src.get('privacy_filtered')
                or guard('CG_CONDITION').search(line) or guard('CG_NEGATED').search(line)
                or (side == 'received' and parent.get('counterparty_sender_id') not in (None, src.get('sender_id')))):
            return -1
        if matches:
            numbers = {guard('cg_ordinal')(x, 40) for x in matches}
            if len(numbers) != 1 or (count > 0 and count not in numbers):
                return -1
            count = numbers.pop()
            if not guard('CG_NONASSERTIVE').search(line):
                if (proposed and proposed != side) or mid == message['message_id']:
                    agreed = True
                proposed = side
        elif proposed != side:
            agreed = True
    if not count:
        return 0
    if (not agreed or not 2 <= count <= 40 or message.get('conversation_type') == 'group'
            or message.get('source_text_complete') is False or state.get('focus_id') != parent['inquiry_id']
            or parent.get('status') != 'draft' or parent.get('issues') or parent.get('price_under_negotiation')
            or parent['inquiry_id'] in state.get('blocked_inquiries', {})
            or any(d.get('inquiry_id') == parent['inquiry_id'] for d in state.get('deals') or [])
            or not _fb_split_reference(message, state, [parent])
            or guard('CG_NONASSERTIVE').search(current) or guard('CG_NEGATED').search(current) or guard('CG_ACCOUNT_QUESTION').search(current)):
        return -1
    return count


def _fb_split_payment_events(message, state, e, parent, count, guard):
    """每行独立报量、期限及发户。普通分配说明仍交由 fb_allocation 处理。"""
    fields = parent['fields']
    lines = [line.strip() for line in message['raw_text'].splitlines() if line.strip()]
    payees = [FB_PAYEE.search(line) for line in lines]
    if len(lines) < 2 or not all(payees):
        return None
    slot = guard('cg_lender_slot')(fields.get('funding_direction'))
    if (len(lines) != count or not slot or parent.get('source_quote_id')
            or message['message_direction'] == 'received' and parent.get('counterparty_sender_id') not in (None, message['sender_id'])
            or fields.get('our_account_raw') or fields.get('counterparty_account_raw')
            or state.get('business_date') != e['_date'](message)
            or not all(fields.get(k) and e['_proof_complete'](parent['field_sources'].get(k), state)
                       for k in ('funding_direction', 'tenor', 'amount_wan', 'rate_pct'))):
        return []
    events, names, total = [], set(), Decimal(0)
    profile = extract_identity_profile(message, state)
    for line, transfer in zip(lines, payees):
        head = chinese_amount_view(line[:transfer.start()].strip())
        amount = FB_AMOUNT.match(head)
        amounts = e['_amounts'](line)
        if (not amount or len(FB_PAYEE.findall(line)) != 1 or not FB_TENOR.fullmatch(head[amount.end():].strip())
                or e['_source_tenors'](line) != {fields['tenor']} or e['_rates'](line)
                or len(amounts) != 1 or not e['_exact_money_terms'](line, amounts)
                or not fb_valid_payee(transfer) or not guard('cg_account_shape_ok')(transfer[1], state)
                or guard('cg_account_slot')(transfer[1], dict(message, raw_text=line), fields['funding_direction']) != slot):
            return []
        name = transfer[1]
        if slot == 'our_account_raw' and _fb_is_blocked_our_account(name, profile):
            return []
        trader = line[transfer.end():].strip(' ，,。!！')
        names.add(e['_norm'](name).casefold())
        total += Decimal(str(amounts[0]))
        terms = {slot: name, 'amount_wan': amounts[0], 'tenor': fields['tenor']}
        if trader:
            trader_key = guard('CG_TRADER_OF')[slot]
            if (not re.fullmatch(r'[\u4e00-\u9fff]{2,4}', trader) or _FB_TRADER_FORBID_RE.search(trader)
                    or guard('cg_is_ack')(trader) or guard('cg_is_decoration')(trader) or not _fb_terms_identity(line, name, trader)
                    or fields.get(trader_key) not in (None, '', trader)):
                return []
            terms[trader_key] = trader
        event = {'event_type': 'open', 'fields': terms,
                 'field_sources': {k: [message['message_id']] for k in terms}}
        if not events:
            event.update(event_type='update', target_id=parent['inquiry_id'])
        events.append(event)
    if len(names) != len(lines) or total != Decimal(str(fields['amount_wan'])):
        return []
    return events


def _fb_split_receipt(message, state, e, active, guard):
    """同一分户消息上的逐笔回执，只补同一行有证据的借款户。"""
    if not 2 <= len(active) <= 40 or message.get('conversation_type') == 'group':
        return None
    slot = guard('cg_lender_slot')(active[0]['fields'].get('funding_direction'))
    if not slot:
        return None
    peer = 'counterparty_account_raw' if slot == 'our_account_raw' else 'our_account_raw'
    by_name, origins = {}, set()
    for item in active:
        f, proof = item['fields'], item['field_sources']
        if not f.get(slot) or guard('cg_lender_slot')(f.get('funding_direction')) != slot:
            return None
        ids = proof.get(slot, {}).get('message_ids') or []
        if len(ids) != 1 or proof.get('amount_wan', {}).get('message_ids') != ids:
            return None
        origins.add(ids[0])
        by_name[f[slot]] = item
    if len(origins) != 1 or len(by_name) != len(active):
        return None
    origin = origins.pop()
    source = state['sources'].get(origin) or {}
    if set(FB_PAYEE.findall(source.get('raw_text', ''))) != set(by_name):
        return None
    raw = message['raw_text']
    if not any(t in by_name for t in FB_PAYEE.findall(raw)):
        return None
    if (message.get('source_text_complete') is False or source.get('source_text_complete') is False
            or not _fb_split_reference(message, state, active, origin)
            or any(i.get('issues') or i['inquiry_id'] in state.get('blocked_inquiries', {}) for i in active)
            or source.get('message_direction') == message['message_direction']
            or (slot == 'our_account_raw') != (message['message_direction'] == 'received')
            or message['message_direction'] == 'received' and any(
                i.get('counterparty_sender_id') not in (None, message['sender_id']) for i in active)
            or guard('CG_NEGATED').search(raw) or guard('CG_CONDITION').search(raw) or guard('CG_NONASSERTIVE').search(raw)):
        return []
    tokenize = globals().get('tokenize_financial')
    if tokenize is None:
        from huaxia.source_evidence import tokenize_financial as tokenize
    events, seen = [], set()
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        payee = FB_PAYEE.search(line)
        borrower = fb_account(line, state, guard)
        if not payee and not borrower:
            # 附随编号行不能当作另一笔或用其中的小数改价。
            if (not any(t['type'] == 'identifier' for t in tokenize(line))
                    or e['_amounts'](line) or e['_source_tenors'](line) or re.search(r'价格|利率|押|券|改|撤|成交', line)):
                return None
            continue
        if (not payee or not borrower or payee[1] not in by_name or len(FB_PAYEE.findall(line)) != 1):
            return []
        body = line.replace(borrower, ' ' * len(borrower), 1).replace(payee[1], ' ' * len(payee[1]), 1)
        parent = by_name[payee[1]]
        f = parent['fields']
        if (payee[1] in seen or borrower == payee[1] or f.get(peer) not in (None, '', borrower)
                or guard('CG_NONASSERTIVE').search(line)
                or FB_ACTION.search(line) or e['_rates'](line)
                or e['_amounts'](body) != [f['amount_wan']] or e['_source_tenors'](body) != {f['tenor']}
                or e['_direction_from_source'](dict(message, raw_text=line), 'sender') != f['funding_direction']):
            return []
        seen.add(payee[1])
        events.append({'event_type':'update', 'target_id':parent['inquiry_id'], 'fields':{peer:borrower},
                       'field_sources':{peer:[message['message_id']]}})
    return events if len(events) == len(active) else []


def fb_split_plan(message, state, e, active, *, updates_parent=False):
    """返回约定笔数与逐行事件。None 留给通用规则，空列表明确拒收。"""
    if not active:
        return 0, None
    guard = globals().get('_guard_handler')
    if guard is None:
        from huaxia import context_guards
        guard = vars(context_guards).__getitem__
    raw = message['raw_text']
    if len(active) > 1:
        return 0, _fb_split_receipt(message, state, e, active, guard) if FB_PAYEE.search(raw) else None
    count = _fb_split_count(message, state, active[0], guard)
    if not count:
        return 0, None
    if count < 0 and (message.get('source_text_complete') is False or any(
            message.get(k) is not None for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot',
                                                'target_quote_id', 'target_ordinal'))):
        return count, []
    # 独立行情无需继承旧拆分意见。已约定且与父单同期限同总量的明细，仍要过提交校验。
    if not _FB_SPLIT_COUNT.search(raw) and not updates_parent:
        lines = [line for line in raw.splitlines() if line.strip()]
        if guard('CG_NEW_ORDER').search(raw):
            return 0, None
        if all(_FB_DIR_VERB_RE.search(line) and e['_source_tenors'](line) for line in lines):
            old = active[0]['fields']
            if (count < 0 or e['_source_tenors'](raw) != {old.get('tenor')}
                    or sum(Decimal(str(n)) for n in e['_amounts'](raw)) != Decimal(str(old.get('amount_wan') or 0))):
                return 0, None
    return count, _fb_split_payment_events(message, state, e, active[0], count, guard)


def fb_allocation(message, state, e, guard, lines):
    """主单金额和分户金额分层读取。子行以发单对象为界，不把随附的券表当作分户。"""
    header = lines[0]
    account = fb_account(header, state, guard)
    periods, totals = e['_source_tenors'](header), e['_amounts'](header)
    header_subj = _fb_dir_subject(header, message, state)
    direction = e['_direction_from_source']({**message, 'raw_text': header}, header_subj)
    if not account or not direction or len(periods) != 1 or not totals:
        return None
    header_rates = e['_rates'](header)
    if (len(totals) != 1 or len(set(header_rates)) > 1
            or guard('CG_NONASSERTIVE').search(header)
            or not e['_exact_money_terms'](header, totals, header_rates)):
        return fb_fact(message, state, e, 'ALLOCATION_UNCLEAR', warning='分户主单的量价或指令待核')
    tenor = next(iter(periods))
    children = []
    for index, line in enumerate(lines[1:], 2):
        transfer = FB_PAYEE.search(line)
        if not transfer and not FB_AMOUNT.search(line):
            if re.search(r'发给|发到|不做|不要了|暂缓|作废|待定', line):
                return fb_fact(message, state, e, 'ALLOCATION_UNCLEAR', warning='分户附言有残缺或否定，请核对')
            continue  # 质押附表可有估值和折扣，不作为分户利率。
        amounts = e['_amounts'](line)
        rates = e['_rates'](line)
        if (not fb_valid_payee(transfer) or len(amounts) != 1 or len(rates) > 1
                or not e['_exact_money_terms'](line, amounts, rates)
                or guard('CG_NONASSERTIVE').search(line) or re.search(r'不用发|不要发|不发|暂不|撤|改为|换成', line)):
            return fb_fact(message, state, e, 'ALLOCATION_UNCLEAR', warning='分配对象或金额待核')
        children.append({'account': transfer[1], 'amount_wan': amounts[0],
                         'rate_pct': rates[0] if rates else None, 'source_line': index})
    if len(children) < 2:
        return None
    if len(children) > 40 or sum(Decimal(str(c['amount_wan'])) for c in children) != Decimal(str(totals[0])):
        return fb_fact(message, state, e, 'ALLOCATION_MISMATCH', warning='分户明细与总额不一致')
    rates = set(header_rates) | {c['rate_pct'] for c in children if c['rate_pct'] is not None}
    if len(rates) > 1 and (header_rates or any(c['rate_pct'] is None for c in children)):
        return fb_fact(message, state, e, 'ALLOCATION_UNCLEAR', warning='分户利率与主单冲突或适用范围不明')
    common_rate = next(iter(rates)) if len(rates) == 1 else None
    sent = message['message_direction'] == 'sent' or header_subj == 'local'
    slot, other = ('our_account_raw', 'counterparty_account_raw') if sent else ('counterparty_account_raw', 'our_account_raw')
    common = {slot: account, 'tenor': tenor, 'funding_direction': direction, 'amount_wan': totals[0]}
    if common_rate is not None:
        common['rate_pct'] = common_rate
    # 各分户独立报价时逐行保留；不能删除价格条件后再去匹配一笔历史成交。
    matches = [i for i in state.get('inquiries', []) if len(rates) <= 1 and i.get('status') != 'cancelled'
               and i.get('inquiry_id') not in state.get('blocked_inquiries', {})
               and all(i['fields'].get(k) == v for k, v in common.items())
               and (sent or i.get('counterparty_sender_id') == message['sender_id'])]
    parent = matches[0]['inquiry_id'] if len(matches) == 1 else None
    confirmed = bool(parent and any(d.get('inquiry_id') == parent and d.get('status') == 'confirmed'
                                    for d in state.get('deals', [])))
    allocation = {'parent_id': parent or e['_id']('al-', message, 0), 'total_wan': totals[0],
                  'intent': '成交' if confirmed else '询价', 'children': children,
                  'confirmed': confirmed, 'activated': False, 'source_message_id': message['message_id']}
    rows = []
    for child in children:
        fields = {**common, other: child['account'], 'amount_wan': child['amount_wan']}
        if child['rate_pct'] is not None:
            fields['rate_pct'] = child['rate_pct']
        rows.append({'intent': allocation['intent'], 'fields': fields, 'inquiry_id': parent})
    warning = '分户对应多笔在谈业务，请确认原单' if len(matches) > 1 else ''
    return fb_fact(message, state, e, 'ACCOUNT_ALLOCATION', rows, warning, allocation=allocation)


def fb_list(message, state, e, guard, lines):
    """一行一个明确账户和一组本方要素。重列保留明细，不能把旧单的存在当作拒绝拆行的理由。"""
    # 清单的笔数声明可以和首笔同一行。只剥离不带交易要素的标题，原文仍是所有行的证据。
    header = re.match(r'^([\u4e00-\u9fff\d \t]{1,18})[:：]\s*(.+)$', lines[0])
    if header:
        title = header[1].strip()
        count = re.search(r'(\d{1,2}|[一二两三四五六七八九十]{1,3})\s*笔', title)
        if (count and re.search(r'资金|回购|交易|询价|出|借|融入|融出', title)
                and not re.search(r'报价|行情|更正|改|换|历史|昨天|昨日|已|撤|转|成交|作废|假设|考虑|暂|取消|合并|试|参考|预|待|不|或', title)
                and not re.search(r'\d', title[:count.start()] + title[count.end():])
                and fb_account(header[2], state, guard)):
            if guard('cg_ordinal')(count[1], len(lines)) != len(lines):
                return fb_fact(message, state, e, 'UNCONFIRMED_LIST', warning='清单声明笔数与明细不一致，请核对')
            lines = [header[2], *lines[1:]]
    sent = message['message_direction'] == 'sent'
    fields_list = []
    subjects_list = []
    uncertain = False
    for line in lines:
        account = fb_account(line, state, guard)
        if not account or FB_PAYEE.search(line):
            return None
        body = line.partition(account)[2].strip()
        if (guard('CG_NONASSERTIVE').search(body) or guard('CG_DEAL_NEGATION').search(body)
                or re.search(r'约|左右|上下|起量|起步|至少|最低|最多|或(?:者)?|以下|以上|以内|起(?:做|借)?|多|余量', body)):
            uncertain = True
        subj = _fb_dir_subject(line, message, state)
        src_text = line if subj == 'local' else body
        direction = e['_direction_from_source']({**message, 'raw_text': src_text}, subj)
        amounts, tenors, rates = e['_amounts'](body), e['_source_tenors'](body), e['_rates'](body)
        if not e['_exact_money_terms'](body, amounts, rates) or len(rates) > 1:
            uncertain = True
        if not direction or len(amounts) != 1 or len(tenors) != 1:
            return None
        line_slot = 'our_account_raw' if (sent or subj == 'local') else 'counterparty_account_raw'
        fields = {line_slot: account, 'funding_direction': direction, 'amount_wan': amounts[0],
                  'tenor': next(iter(tenors))}
        if rates:
            fields['rate_pct'] = rates[0]
        fields_list.append(fields)
        subjects_list.append(subj)
    unique = {tuple(sorted(f.items())) for f in fields_list}
    if uncertain or len(unique) != len(fields_list):
        return fb_fact(message, state, e, 'UNCONFIRMED_LIST', warning='清单含试探、数量限制或重复项，请确认后再处理')
    active = [i for i in state.get('inquiries', []) if i.get('status') != 'cancelled'
              and (sent or i.get('counterparty_sender_id') == message['sender_id'])]
    if any(
        all(i['fields'].get(k) == f[k] for k in (('our_account_raw' if 'our_account_raw' in f else 'counterparty_account_raw'), 'tenor', 'funding_direction'))
        for f in fields_list for i in active
    ):
        rows = [{'intent': '询价', 'fields': f} for f in fields_list]
        return fb_fact(message, state, e, 'INQUIRY_RELIST', rows, '清单与在谈业务重合，请核对新增或修改范围')
    events = [
        ({'event_type': 'open', 'fields': f, 'direction_subject': subj} if subj != 'sender' else {'event_type': 'open', 'fields': f})
        for f, subj in zip(fields_list, subjects_list)
    ]
    return e['apply_events'](message, state, events)


def fb_board(message, state, e, lines):
    """多列行情按每行的期限位置展开。标有条件的参考表不参与可交易报价的自动继承。"""
    if not (re.search(r'利率|报价|资金价|价格|点位|成本|年化|利息|价目|参考价|指导价|单价|定价|费率|收益率|[价率点][：:]?\s*$', lines[0]) and len(lines) > 1):
        return None
    if FB_TENOR.search(lines[0]) or e['_amounts'](lines[0]):
        return None
    rows = []
    for line in lines[1:]:
        periods = list(FB_TENOR.finditer(line))
        if not periods or e['_amounts'](line) or re.search(r'成交|撤销|修改|改为|发单|[?？]', line):
            return None
        scope = line[:periods[0].start()].strip(' ，,：:')
        for index, term in enumerate(periods):
            stop = periods[index + 1].start() if index + 1 < len(periods) else len(line)
            segment = line[term.end():stop]
            rate = re.match(r'\s*[:：]?\s*(\d+(?:\.\d+)?)\s*[%％]', segment)
            fields = {'tenor': e['_tenor'](term[0])}
            if rate:
                fields['rate_pct'] = float(rate[1])
            elif not re.fullmatch(r'[\s，,。：:]*((?:单独|单|另|再|详|需)?(?:询|问|议)(?:价|询)?|无|空|不报|待定|面议|可谈|无价|暂不|没价|暂无|不做|不出|不接|--)[\s，,。]*', segment):
                return None
            if scope:
                fields['other_requirements_raw'] = scope
            rows.append({'intent': '行情', 'fields': fields})
    if 2 <= len(rows) <= 40 and any('rate_pct' in r['fields'] for r in rows):
        return fb_fact(message, state, e, 'INDICATIVE_RATES', rows)
    return None


def fb_offers_with_conditions(message, state, e, lines, guard):
    """资金报价后独立列示对券条件时，先核对各档。带券单、修改指令或不可归属的价格仍交原流程。"""
    footer = lines[-1]
    if (not re.search(r'[对验兑]券', footer) or FB_TENOR.search(footer)
            or re.search(r'通过|拒绝|可押|折扣|券码|代码|清单|债券名称|[0-9]{6,12}\.[A-Za-z]{2,4}|[?？]', footer)
            or guard('CG_NONASSERTIVE').search('\n'.join(lines[:-1]))):
        return None
    events = []
    for line in lines[:-1]:
        subj = _fb_dir_subject(line, message, state)
        if (subj == 'sender' and not re.match(r'^(?:借出|出借|借|出|融入|融出|正回购|逆回购)', line)) or re.search(r'成交|确认|改|换|补|发给|发单|给我|给你', line):
            return None
        direction = e['_direction_from_source']({**message, 'raw_text': line}, subj)
        periods = list(FB_TENOR.finditer(line))
        price_count = len(e['_rates'](line))
        if not direction or not periods or price_count not in (0, len(periods)):
            return None
        for pos, term in enumerate(periods):
            stop = periods[pos + 1].start() if pos + 1 < len(periods) else len(line)
            segment = line[term.end():stop]
            rates, amounts = e['_rates'](segment), e['_amounts'](segment)
            if len(rates) != (1 if price_count else 0) or len(amounts) > 1:
                return None
            fields = {'tenor': e['_tenor'](term[0]), 'funding_direction': direction}
            if rates:
                fields['rate_pct'] = rates[0]
            if amounts and not e['_quote_limits'](segment)['min_ticket_wan']:
                fields['amount_wan'] = amounts[0]
            ev = {'event_type': 'quote', 'fields': fields}
            if subj != 'sender':
                ev['direction_subject'] = subj
            events.append(ev)
    if not 2 <= len(events) <= 40:
        return None
    result = e['apply_events'](message, state, events)
    if result.get('processing_status') == 'ok':
        result['independent_market'] = True
        # 附注中的裸数字没有角色和市场，不能静默认定为券码。
        if re.search(r'(?<!\d)\d{6,12}(?!\d)', footer):
            result['issues'].append({'message_id': message['message_id'], 'code': 'COLLATERAL_FOOTER_UNRESOLVED'})
            result['processing_status'] = 'needs_clarification'
        return result
    return None


def fb_resolve_amount(message, state, e, guard, raw, amounts):
    """同一方紧接上轮明确择一，只解除唯一询价的金额冲突。"""
    if (len(set(amounts)) != 2 or not guard('CG_RESOLUTION').search(raw)
            or guard('CG_NONASSERTIVE').search(raw) or guard('CG_KEEP').search(raw)
            or re.search(r'(?:不|不是|不要|不能|不再|未|别|勿|无需|并非)\s*以|未定|待核|待查|成交|撤|清算|押券|账户|户名|拆分|分笔', raw)
            or e['_rates'](raw) or e['_source_tenors'](raw) or not e['_exact_money_terms'](raw, amounts)):
        return None
    active = [i for i in state.get('inquiries') or [] if i.get('status') != 'cancelled']
    if len(active) != 1:
        return None
    target = active[0]
    issues = target.get('issues') or []
    if (target.get('status') != 'needs_clarification' or target['fields'].get('amount_wan') is not None
            or target.get('missing_fields') != ['amount_wan'] or len(issues) != 1
            or not isinstance(issues[0], str) or not re.search(r'金额|数量|本金|amount|volume', issues[0], re.I)
            or re.search(r'利率|价格|账户|方向|期限|交易员|rate|account|direction|tenor|trader', issues[0], re.I)
            or target.get('review_status') == 'needs_clarification'
            or target['inquiry_id'] in (state.get('blocked_inquiries') or {})
            or not guard('cg_bound_participant')(target, message)):
        return None
    prior_id = target.get('updated_message_id')
    prior = (state.get('sources') or {}).get(prior_id) or {}
    if (not prior or state.get('last_message_id') != prior_id or prior.get('source_text_complete') is False
            or prior.get('sender_id') != message.get('sender_id')
            or prior.get('message_direction') != message.get('message_direction')
            or e['_privacy_filtered'](prior) or set(e['_amounts'](prior['raw_text'])) != set(amounts)):
        return None
    choices = []
    for token in FB_AMOUNT.finditer(raw):
        prefix, suffix = raw[:token.start()], raw[token.end():]
        if (re.search(r'以\s*(?:金额|本金)?\s*[:：]?\s*$', prefix)
                and re.match(r'^\s*为准', suffix)):
            choices.extend(e['_amounts'](token[0]))
    if len(choices) != 1 or choices[0] not in amounts:
        return None
    return e['apply_events'](message, state, [{
        'event_type': 'update', 'target_id': target['inquiry_id'], 'resolve_issues': True,
        'fields': {'amount_wan': choices[0]}, 'field_sources': {'amount_wan': [message['message_id']]},
    }])


def fb_distinct_amounts(message, state, e, guard, raw):
    """需求总量与分配量、原总量与本次追加量，均不沿用对方历史库存量。"""
    matches = list(FB_AMOUNT.finditer(raw))
    tenors = e['_source_tenors'](raw)
    if len(matches) != 2 or len(tenors) != 1 or e['_rates'](raw):
        return None
    subj = _fb_dir_subject(raw, message, state)
    direction = e['_direction_from_source'](message, subj)
    if not direction or re.search(r'或|大约|左右|以上|以下|起量|[?？]', raw):
        return None
    candidates = [e['_amounts'](m[0]) for m in matches]
    if any(len(amounts) != 1 or amounts[0] <= 0 for amounts in candidates):
        return None
    values = [amounts[0] for amounts in candidates]
    account = fb_account(raw, state, guard)
    transfer = FB_PAYEE.search(raw[matches[1].end():])
    sent = message['message_direction'] == 'sent' or subj == 'local'
    own, peer = ('our_account_raw', 'counterparty_account_raw') if sent else ('counterparty_account_raw', 'our_account_raw')
    fields = {'funding_direction': direction, 'tenor': next(iter(tenors))}
    if not all(math.isfinite(x) for x in values):
        return None
    if account and fb_valid_payee(transfer) and values[0] >= values[1]:
        fields.update({own: account, peer: transfer[1], 'amount_wan': values[0]})
        reason = 'DEMAND_WITH_ALLOCATION'
    elif re.search(r'(?:再|另|还|追加)(?:来|拿|给|借|需要|要|缺|加)', raw[matches[0].end():matches[1].start()]):
        fields['amount_wan'] = values[1]
        reason = 'ADDITIONAL_DEMAND'
    else:
        return None
    # 价格引用按正式询价的限额、期限、对手规则单独验证。不得把对方总量连带填入。
    candidate = {'fields': fields, 'field_sources': {}, 'issues': [],
                 'counterparty_sender_id': None if sent else message['sender_id']}
    e['_quote_inheritance'](state, candidate, message)
    proof = candidate['field_sources'].get('rate_pct') or {}
    row = {'intent': '询价', 'fields': fields, 'rate_source': proof.get('quote_id')}
    return fb_fact(message, state, e, reason, [row],
                   amount_owner='our' if sent else 'counter', amount_source=reason)


def fb_direct_inquiry(message, state, e, guard, raw):
    """具名账户的单档回购属于询价。先认账户及主体，再匹配同方向同期限的对侧回复。"""
    if (guard('CG_CONDITION').search(raw) or guard('CG_NEGATED').search(raw)
            or guard('CG_THIRD_PARTY').search(raw)
            or re.search(r'撤|改|取消|换券|不借|不出|另起|另开|分别|或者|报价表|库存|全场|广播|成交|done|'
                         r'交易员|经办|联系人|交易对手|通知|委托|经理', raw, re.I)):
        return None
    tenors = e['_source_tenors'](raw)
    if len(tenors) != 1:
        return None
    tenor = next(iter(tenors))
    amounts, rates = e['_amounts'](raw), e['_rates'](raw)
    if len(amounts) > 1 or len(rates) > 1 or not e['_exact_money_terms'](raw, amounts, rates):
        return None
    subject = _fb_dir_subject(raw, message, state)
    direction = e['_direction_from_source'](message, subject)
    if not direction:
        return None
    fields = {'funding_direction': direction, 'tenor': tenor}
    if guard('CG_INSTRUCTION_QUESTION').search(raw):
        # 明确询问对侧能否借出或融入，只记所问的期限和方向，不生成报价和金额。
        # 无数字期限词（隔夜/O/N/ON）本身已是明确期限，允许走此问句快路径。
        has_named_tenor = bool(re.search(r'隔夜|O/N|(?<![A-Za-z])ON(?![A-Za-z])', raw, re.I))
        if (state.get('inquiries') or state.get('quotes') or rates or amounts
                or not re.search(r'你们?|贵司|贵行|有老板|谁|出不出|借不借|能出|能借', raw)
                or (guard('cg_no_numeric_question')(message) and not has_named_tenor)):
            return None
        return e['apply_events'](message, state, [{'event_type': 'open', 'fields': fields},
                                                  {'event_type': 'question', 'question_field': 'acceptance'}])
    if guard('CG_DEAL_NEGATION').search(raw):
        return None
    # 单档和清单采用同一户名边界。只在识别副本里剥离句首时间，原始消息仍作为字段证据。
    account_text = FB_ACCOUNT_TIME_PREFIX.sub('', raw)
    if subject == 'local':
        verb = _FB_DIR_VERB_RE.search(account_text)
        if verb:
            lead = _FB_SUBJECT_PAUSE.sub('', account_text[:verb.start()])
            lead = re.sub(r'^(?:我方|本方)\s*', '', lead).strip()
            body = account_text[verb.end():]
            # 裸机构的单档量价是本方行情，不能把机构当成产品开户。
            if (lead in (extract_identity_profile(message, state).get('org_aliases') or ())
                    and amounts and rates and re.fullmatch(
                        r'\s*(?:' + FB_TENOR.pattern + r')\s*(?:' + FB_AMOUNT.pattern
                        + r')\s+\d+(?:\.\d+)?\s*[%％]?[!！。~～\s]*', body, re.I)):
                fields.update(rate_pct=rates[0], amount_wan=amounts[0])
                return e['apply_events'](message, state, [{'event_type': 'quote', 'fields': fields,
                                                          'direction_subject': 'local'}])
            account_text = lead + account_text[verb.start():]
    accounts = list(re.finditer(
        r'(?:^|[\s，,：:；;。])([\w（）()—－-]{2,48}?(?:号|户|计划|产品))\s*(?=正回购|逆回购|借出|出借|借|出|融入|融出)', account_text))
    if len(accounts) != 1 or not guard('cg_account_shape_ok')(accounts[0][1], state):
        return None
    if not rates and not amounts and state.get('inquiries'):
        return None
    account = accounts[0]
    own = message['message_direction'] == 'sent' or subject == 'local'
    slot = 'our_account_raw' if own else 'counterparty_account_raw'
    fields[slot] = account[1]
    if rates:
        fields['rate_pct'] = rates[0]
    if amounts:
        fields['amount_wan'] = amounts[0]
    remainder = account_text[account.end():]
    transfer = re.search(r'(?<![不没未])发(?:给|到)?\s*(?:账户|户名)?[：:]?\s*([\w（）()—－-]{2,60})(?=$|[\s，,。；;])',
                         remainder)
    if transfer:
        lender = guard('cg_lender_slot')(direction)
        if (not fb_valid_payee(transfer) or not guard('cg_account_shape_ok')(transfer[1], state)
                or fields.get(lender) not in (None, transfer[1])):
            return None
        fields[lender] = transfer[1]
    # 未消费的人名、机构和额外指令必须保留给完整解析，不能只拿前半句创建资金单。
    if transfer:
        remainder = remainder[:transfer.start()] + ' ' + remainder[transfer.end():]
    peer = re.search(r'(?:对方|对手方|对手|你方|你们|(?<!发)给)(?:的)?\s*(?:账户|产品户|户名|户)?\s*[:：]?\s*'
                     r'([\w（）()—－-]{2,60})(?=$|[\s，,。；;])', remainder)
    if peer:
        other = 'counterparty_account_raw' if own else 'our_account_raw'
        if (not guard('cg_account_shape_ok')(peer[1], state)
                or fields.get(other) not in (None, peer[1]) or fields[slot] == peer[1]):
            return None
        fields[other] = peer[1]
        remainder = remainder[:peer.start()] + ' ' + remainder[peer.end():]
    remainder = re.sub(r'正回购|逆回购|借入|借出|出借|融入|融出|借|出', ' ', remainder)
    remainder = e['SETTLEMENT_TERM'].sub(' ', remainder)
    remainder = FB_TENOR.sub(' ', remainder)
    if '_AMOUNT_SUM_RE' in e:
        remainder = e['_AMOUNT_SUM_RE'].sub(' ', remainder)
    remainder = FB_AMOUNT.sub(' ', chinese_amount_view(remainder) if amounts else remainder)
    remainder = re.sub(r'资金|金额|年化?利率|年化|利率|价格|期限|报价|本金|总量|询价|回购|利息|报量|总额', ' ', remainder)
    if not rates and re.search(r'\d', remainder):
        return None
    if re.sub(r'[\s\d.,，。%％：:！!（）()、+＋]+', '', remainder):
        return None
    event = {'event_type': 'open', 'fields': fields, 'direction_subject': subject,
             'field_sources': {key: [message['message_id']] for key in fields}}
    matching = [i for i in state.get('inquiries') or [] if i.get('status') != 'cancelled'
                and (i.get('fields') or {}).get('tenor') == tenor
                and i['fields'].get('funding_direction') == direction
                and all(i['fields'].get(k) in (None, fields[k]) for k in ('our_account_raw', 'counterparty_account_raw')
                        if fields.get(k))]
    if matching:
        if len(matching) != 1:
            return None
        target = matching[0]
        source = (state.get('sources') or {}).get(target.get('created_message_id')) or {}
        if (source.get('message_direction') == message['message_direction']
                or target['inquiry_id'] in (state.get('blocked_inquiries') or {})
                or not guard('cg_bound_participant')(target, message)
                or any(d.get('inquiry_id') == target['inquiry_id'] and d.get('status') == 'confirmed'
                       for d in state.get('deals') or [])):
            return None
        if (amounts and target['fields'].get('amount_wan') not in (None, amounts[0])
                and not (target.get('status') == 'draft' and _fb_open_amount_request(target, state, e, guard))):
            return fb_fact(message, state, e, 'DRAFT_QUANTITY_CONFLICT', warning='原询价已有金额，请明确改量或另开询价')
        event.update(event_type='update', target_id=target['inquiry_id'])
    return e['apply_events'](message, state, [event])


def fb_independent_quote(message, state, e, guard, raw):
    """对方明确发布的单档行情。只有原句可完整核对时，才独立于在谈询价记入行情池。"""
    third_party = guard('CG_THIRD_PARTY')
    separate = bool(third_party.search(raw))
    if (message.get('message_direction') != 'received' or message.get('reply_snapshot') is not None
            or not (separate or FB_BROADCAST.search(raw))):
        return None
    profile = extract_identity_profile(message, state)
    if has_explicit_own_institution_evidence(raw, profile) or is_external_lookalike(raw, profile):
        return None
    # 明确另属其他交易方的说明只用于隔离目标，不能把限定语里的“你们”当作报价主体。
    body = third_party.sub(' ', raw)
    for clause in re.split(r'[,，。；;\n]', body):
        if (re.search(r'对手|对方|你|贵司|贵行|这笔|那笔|上一笔', clause)
                and (not separate or _FB_DIR_VERB_RE.search(clause) or FB_TENOR.search(clause)
                     or e['_amounts'](clause) or e['_rates'](clause))):
            return None
    if (guard('CG_NONASSERTIVE').search(body) or guard('CG_DEAL_NEGATION').search(body)
            or guard('CG_ANY_INSTRUCTION').search(body) or guard('CG_ORDINAL').search(body)
            or FB_PAYEE.search(body) or FB_GRADE.search(body) or len(_FB_DIR_VERB_RE.findall(body)) != 1
            or any(name in body for name in guard('cg_known_accounts')(state))
            or any(marker in body for marker in guard('CG_ACCOUNT_MARKERS'))
            or re.search(r'成交|交易员|指令|经办|只限|定向|指定|起量|门槛|我方|本方|参考|传闻|预计|据说|待定|拟|'
                         r'询价|问价|给我|承接|还价|补充|加量|再来|拿|验券|对券|贴现|抵押|质押|'
                         r'押|评级|存单|信用债|利率债|国债|政金债|done|tkn|gvn', body, re.I)):
        return None
    tenors, rates, amounts = e['_source_tenors'](body), e['_rates'](body), e['_amounts'](body)
    if (len(tenors) != 1 or len(FB_TENOR.findall(body)) != 1 or len(rates) != 1
            or len(amounts) > 1 or (not separate and not amounts)
            or not e['_exact_money_terms'](body, amounts, rates)):
        return None
    tenor = next(iter(tenors))
    if not separate and any(i.get('status') != 'cancelled' and i['fields'].get('tenor') == tenor
                            for i in state.get('inquiries') or []):
        return None
    direction = e['_direction_from_source'](message, 'sender')
    if not direction or _fb_dir_subject(raw, message, state) != 'sender':
        return None
    # 防止额外报价、起量或多档数字混入同一行。来源不完整和引用消息由调用方拦截。
    rest = FB_TENOR.sub(' ', _FB_DIR_VERB_RE.sub(' ', body))
    rest = FB_AMOUNT.sub(' ', rest)
    rest = re.sub(r'(?<![\d.])(?:\d+\.\d+\s*%?|\d+\s*%)', ' ', rest)
    if re.search(r'\d|%|％|bp', rest, re.I):
        return None
    fields = {'funding_direction': direction, 'tenor': tenor, 'rate_pct': rates[0]}
    if amounts:
        fields['amount_wan'] = amounts[0]
    out = e['apply_events'](message, state, [{'event_type': 'quote', 'fields': fields, 'direction_subject': 'sender'}])
    if out['processing_status'] != 'ok' or len(out['quote_results']) != 1:
        return None
    out['independent_market'] = True
    return out


def fb_pending_rate_turn(message, state, e, guard, raw):
    """未谈定的简价不写入询价。只在原提议的对侧明确承接同一简价时还原利率。"""
    active = [i for i in state.get('inquiries', []) if i.get('status') != 'cancelled']
    if len(active) != 1 or state.get('pending_question') or message.get('reply_snapshot') is not None:
        return None
    inquiry = active[0]
    iid = inquiry['inquiry_id']
    fields = inquiry.get('fields') or {}
    if (not inquiry.get('price_under_negotiation') or fields.get('rate_pct') is not None
            or inquiry.get('status') != 'draft' or inquiry.get('issues') or iid in state.get('blocked_inquiries', {})
            or inquiry.get('review_status') == 'needs_clarification'
            or any(d.get('inquiry_id') == iid and d.get('status') == 'confirmed' for d in state.get('deals') or [])
            or not guard('cg_bound_participant')(inquiry, message)
            or not all(fields.get(k) is not None and e['_proof_complete']((inquiry.get('field_sources') or {}).get(k), state)
                       for k in ('funding_direction', 'tenor'))):
        return None
    sources = state.get('sources') or {}
    origin = sources.get(inquiry.get('created_message_id')) or {}
    requested = re.match(r'^\s*(?!11(?!\d))(\d{2})\s*(?:来|给我)', origin.get('raw_text') or '')
    if (not requested or origin.get('source_text_complete') is False or e['_privacy_filtered'](origin)
            or inquiry.get('updated_message_id') != origin.get('message_id')):
        return None

    # 对侧给出完整的利率时不依赖简价基数，也不要求已谈金额。
    # 只有唯一的在谈询价可补利率。单独利率不构成确认成交。
    full = re.fullmatch(r'[0-9]{1,2}\.[0-9]{1,5}\s*[%％]?[。！!~～\s]*', raw)
    previous = sources.get(state.get('last_message_id')) or {}
    if (full and message.get('conversation_type') != 'group'
            and message.get('sender_id') != origin.get('sender_id')
            and message.get('message_direction') != origin.get('message_direction')
            and (previous.get('message_id') == origin.get('message_id') or state.get('last_topic') == 'collateral')):
        rates = e['_rates'](raw)
        if len(rates) == 1 and not e['_amounts'](raw):
            return e['apply_events'](message, state, [{'event_type': 'update', 'target_id': iid,
                                                      'fields': {'rate_pct': next(iter(rates))}}])
    if fields.get('amount_wan') is None or not e['_proof_complete'](
            (inquiry.get('field_sources') or {}).get('amount_wan'), state):
        return None

    def unconfirmed(source, text):
        return (source.get('sender_id') == origin.get('sender_id')
                and source.get('message_direction') == origin.get('message_direction')
                and source.get('source_text_complete') is not False and not e['_privacy_filtered'](source)
                and not any((e['_rates'](text), e['_amounts'](text), e['_source_tenors'](text),
                             e['_direction_from_source'](source, 'sender')))
                and not guard('CG_NONASSERTIVE').search(text) and not guard('CG_ANY_INSTRUCTION').search(text)
                and not guard('CG_NEW_REQUEST').search(text) and not FB_BROADCAST.search(text)
                and not guard('cg_deal_intent')(text) and not FB_PAYEE.search(text)
                and not any(token in text for token in guard('CG_ACCOUNT_MARKERS'))
                and not re.search(r'成交|撤|取消|清算|结算|[折%％]|bp|done|tkn|gvn|验券|对券|时[间点]', text, re.I)
                and len(re.findall(r'\d+', text)) == 1 and bool(re.search(r'(?<![\d.])(?!11(?!\d))\d{2}(?![\d.])', text)))

    if previous.get('message_id') == origin.get('message_id') and unconfirmed(message, raw):
        # 已有议价状态承载不确定性，不再把口语里的数字建成空行情或整笔的持久冲突。
        return fb_fact(message, state, e, 'UNCONFIRMED_RATE_SHORTHAND', warning='简写利率待对方确认')
    acceptance = re.fullmatch(r'(?!11(?!\d))(\d{2})\s*(?:给你|给吧|给|就按)(?:吧|了|哈)?[。！!~～\s]*', raw)
    if (not acceptance or acceptance[1] != requested[1] or message.get('sender_id') == origin.get('sender_id')
            or message.get('message_direction') == origin.get('message_direction')
            or (previous.get('message_id') != origin.get('message_id')
                and not unconfirmed(previous, previous.get('raw_text') or ''))):
        return None
    basis = e['_shorthand_basis'](state, message, inquiry=inquiry)
    if not basis:
        return None
    rate = float(Decimal(basis[0]) + Decimal(acceptance[1]) / 100)
    return e['apply_events'](message, state, [{'event_type': 'update', 'target_id': iid,
                                              'fields': {'rate_pct': rate}}])


def fb_multi_rate_reply(message, state, e, guard, raw):
    """多档报息及同一问句下复报一档，只继承有明确来源的方向和期限。"""
    rates = e['_rates'](raw)
    single = len(rates) == 1
    if (not 1 <= len(rates) <= 40 or len(set(rates)) != len(rates) or e['_amounts'](raw)
            or not e['_exact_money_terms'](raw, [], rates) or any(e['_quote_limits'](raw).values())
            or guard('CG_NONASSERTIVE').search(raw) or guard('CG_ACCOUNT_QUESTION').search(raw)
            or re.search(r'起量|押|压|担保|评级|对券|只限|成交|撤|收|借|出|改|调整|户|发单|单笔|以上|以下|[+＋\-－/]|bp', raw, re.I)):
        return None
    mid = message['message_id']
    closed = e['_interrupted_quote_refs'](state, message)
    offers = [q for q in state.get('quotes') or []
              if q.get('sender_id') == message.get('sender_id') and q.get('message_direction') == message['message_direction']
              and q.get('source_text_complete') is not False and not q.get('superseded_by_quote_id')
              and q.get('status') not in ('withdrawn', 'cancelled') and not q.get('unresolved_quote_conditions')
              and not q.get('condition_evaluation_required') and q.get('quote_id') not in closed
              and e['_proof_complete']((q.get('field_sources') or {}).get('funding_direction'), state)]
    explicit = e['_source_tenors'](raw)
    if explicit:
        # 同一人紧接一条同期限行情再发多档利率，方向只能由上一条的同期限报价证明。
        if single or len(explicit) != 1 or len(FB_TENOR.findall(raw)) != 1:
            return None
        tenor = next(iter(explicit))
        previous = [q for q in offers if q.get('source_message_id') == state.get('last_message_id')
                    and q.get('fields', {}).get('tenor') == tenor]
        lines = [v.strip() for v in re.split(r'[,，、；;\n]', raw) if v.strip()]
        if (len(lines) == len(rates) + 1 and re.fullmatch(r'[\u4e00-\u9fff]{1,8}', lines[0])
                and not re.search(r'历史|昨日|均值|参考|传闻|听说|上次|他方|别家|对手|已|待|预计|可否|不|取消', lines[0])):
            lines = lines[1:]
        if (len(previous) != 1 or len(lines) != len(rates)
                or any(len(e['_rates'](v)) != 1 or not re.search(r'\d+(?:\.\d+)?\s*[%％]', v) for v in lines)):
            return None
        direction = previous[0]['fields'].get('funding_direction')
        direction_ids = previous[0]['field_sources']['funding_direction']['message_ids']
        proof = {'tenor': [mid], 'funding_direction': [*direction_ids, mid], 'rate_pct': [mid]}
    else:
        # 未写期限时，要求对侧问句同时指明方向和期限，且中途没有新交易要素。
        context = _fb_rate_reply_context(message, state, e, guard, offers, rates[0] if single else None)
        lines = [line.strip() for line in raw.splitlines() if line.strip()]
        if (not context or len(lines) != len(rates)
                or any(not re.fullmatch(r'\d+(?:\.\d+)?\s*[%％][^\d，,；;]{0,18}', line) for line in lines)):
            return None
        tenor, direction, ref = context
        proof = {'tenor': [ref], 'funding_direction': [ref], 'rate_pct': [mid]}
    if not direction:
        return None
    events = [{'event_type': 'quote', 'fields': {'tenor': tenor, 'funding_direction': direction, 'rate_pct': rate},
               'field_sources': proof} for rate in rates]
    result = e['apply_events'](message, state, events)
    return result if result['processing_status'] == 'ok' and len(result['quote_results']) == len(events) else None


def _fb_rate_reply_context(message, state, e, guard, offers, repeated_rate=None):
    pending = state.get('pending_question') or {}
    ref = pending.get('message_id')
    recent = state.get('seen_message_ids', [])[-16:]
    if (ref not in recent or pending.get('question_field') not in ('acceptance', 'rate_pct')
            or pending.get('asked_by') == message.get('message_direction')):
        return None
    sources = state.get('sources') or {}
    question = sources.get(ref) or {}
    periods = e['_source_tenors'](question.get('raw_text') or '')
    if (len(periods) != 1 or question.get('message_direction') != pending.get('asked_by')
            or question.get('sender_id') == message.get('sender_id')):
        return None
    direction = e['_direction_from_source'](question, _fb_dir_subject(question['raw_text'], question, state))
    tenor = next(iter(periods))
    repeated = False
    for mid in recent[recent.index(ref):]:
        src = sources.get(mid)
        if not src or src.get('source_text_complete') is False or e['_privacy_filtered'](src):
            return None
        text = src.get('raw_text') or ''
        if mid != ref and (not text or FB_OFFER_INTERRUPTED.search(text) or guard('cg_deal_intent')(text)
                           or guard('CG_ANY_INSTRUCTION').search(text) or e['_source_tenors'](text)
                           or e['_amounts'](text) or e['_direction_from_source'](src, 'sender')):
            return None
        if mid == ref or not e['_rates'](text):
            continue
        # 只允许穿过同一发言人、同一问句下完整有效的一组多档答息，不能借上轮总量。
        tiers = [q for q in offers if q.get('source_message_id') == mid]
        if (repeated_rate is None or repeated or len(tiers) < 2 or len(tiers) != len(e['_rates'](text))
                or repeated_rate not in e['_rates'](text) or src.get('sender_id') != message.get('sender_id')
                or src.get('message_direction') != message.get('message_direction')
                or any(q.get('review_status') == 'needs_clarification'
                       or q['fields'].get('tenor') != tenor or q['fields'].get('funding_direction') != direction
                       or q['fields'].get('amount_wan') is not None
                       or any(q['field_sources'].get(k, {}).get('message_ids') != [src_id]
                              or not e['_proof_complete'](q['field_sources'].get(k), state)
                              for k, src_id in (('tenor', ref), ('funding_direction', ref), ('rate_pct', mid)))
                       for q in tiers)):
            return None
        repeated = True
    if repeated_rate is not None and not repeated:
        return None
    if not any(q.get('fields', {}).get('tenor') == tenor and q['fields'].get('funding_direction') == direction
               for q in offers):
        return None
    return tenor, direction, ref


def fb_quote_reply(message, state, e, guard, raw):
    """无在办询价时，明确的问息、答息与对同一期限承量分别处理。"""
    if (not state.get('quotes') or state.get('inquiries') or state.get('deals')
            or message.get('reply_snapshot') is not None or message.get('conversation_type') == 'group'
            or guard('CG_CONDITION').search(raw) or guard('CG_NEGATED').search(raw)
            or guard('CG_ANY_INSTRUCTION').search(raw) or guard('CG_THIRD_PARTY').search(raw)
            or e['_direction_from_source'](message, 'sender')):
        return None
    if '\n' in raw or len(e['_rates'](raw)) > 1:
        return fb_multi_rate_reply(message, state, e, guard, raw)
    if (re.fullmatch(r'\d+(?:\.\d+)?\s*[%％][a-zA-Z\u4e00-\u9fff~～。.!！\s]{0,10}', raw)
            and not re.search(r'价|参考|行情|上限|下限|起|以内|以上|要|拿|成交|不|没|历史|昨天|明天|等|暂|问|考虑|只|给|昨日|传闻|听说|上次|他方|别家|对手|已|待|预计|可否', raw)
            and not guard('cg_deal_intent')(raw) and not FB_OFFER_INTERRUPTED.search(raw)
            and not any(token in raw for token in guard('CG_ACCOUNT_MARKERS'))):
        repeated = fb_multi_rate_reply(message, state, e, guard, raw)
        if repeated is not None:
            return repeated
    rates, amounts, tenors = e['_rates'](raw), e['_amounts'](raw), e['_source_tenors'](raw)
    if not e['_exact_money_terms'](raw, amounts, rates):
        return None
    field = guard('CG_FIELD').search(raw)
    price = field and field.lastgroup == 'rate' and not amounts and not tenors
    taking = len(tenors) == 1 and len(amounts) == 1 and not rates
    if not (price or taking):
        return None
    # 不在这里解释复合报价、门槛、账户、利差和其他标的。
    rest = FB_TENOR.sub(' ', FB_AMOUNT.sub(' ', raw))
    rest = re.sub(r'\d+[.]\d+', ' ', rest)
    if re.sub(r'[\s，。:：.,!！?？~～%％]|我方|我们|我要|要|来|给我|拿|接|收|借|想要|可给|的|哈|吧|'
              r'利率|价格|年化|报价|资金|可以|行|几|啥|多少|呢|点', '', rest):
        return None
    order = state.get('seen_message_ids', [])[-16:]
    sources = state.get('sources') or {}
    closed = e['_interrupted_quote_refs'](state, message)
    # 不能跨过已截断的消息补行情。完整消息中明确的停报与否定由两条解析路径共用。
    for index in range(len(order) - 1, -1, -1):
        source = sources.get(order[index]) or {}
        if not source or source.get('source_text_complete') is False or e['_privacy_filtered'](source):
            order = order[index + 1:]
            break
    offers = []
    unusable = []
    # 答息本轮给出了利率，上文只需有同一方向与期限。承量才要求报价本身有完整利率证据。
    required = ('tenor', 'funding_direction') if price else ('tenor', 'funding_direction', 'rate_pct')
    for q in state['quotes']:
        f = q.get('fields') or {}
        if q.get('source_message_id') not in order or q.get('quote_id') in closed:
            continue
        if (q.get('status') in ('cancelled', 'withdrawn') or q.get('superseded_by_quote_id')
                or q.get('review_status') == 'needs_clarification' or q.get('source_text_complete') is False
                or q.get('condition_evaluation_required') or q.get('unresolved_quote_conditions')
                or not f.get('funding_direction') or not f.get('tenor') or (taking and f.get('rate_pct') is None)
                or not all(e['_proof_complete']((q.get('field_sources') or {}).get(k), state) for k in required)):
            if f.get('tenor') and (price or q.get('message_direction') != message.get('message_direction')):
                unusable.append(q)
            continue
        if taking and (q.get('message_direction') == message.get('message_direction')
                       or q.get('sender_id') == message.get('sender_id') or f['tenor'] not in tenors):
            continue
        offers.append(q)
    if len({(q['fields']['tenor'], q['fields']['funding_direction']) for q in offers}) != 1:
        return None
    if price:
        latest = max(e['_instant'](q) for q in offers)
        if any(e['_instant'](q) >= latest for q in unusable):
            return None
    if price and not rates and guard('CG_ACCOUNT_QUESTION').search(raw):
        event = {'event_type': 'question', 'question_field': 'rate_pct'}
    elif price and len(rates) == 1:
        pending = state.get('pending_question') or {}
        question = sources.get(pending.get('message_id')) or {}
        if (not question or question.get('source_text_complete') is False or e['_privacy_filtered'](question)
                or pending.get('question_field') != 'rate_pct' or pending.get('asked_by') == message.get('message_direction')
                or pending.get('message_id') != state.get('last_message_id')
                or guard('CG_NONASSERTIVE').search(raw) or guard('CG_ACCOUNT_QUESTION').search(raw)):
            return None
        same_side = [q for q in offers if q.get('sender_id') == message.get('sender_id')
                     and q.get('message_direction') == message.get('message_direction')]
        if not same_side:
            return None
        previous = same_side[-1]
        base = {k: previous['fields'][k] for k in ('tenor', 'funding_direction')}
        proof = {k: previous['field_sources'][k]['message_ids'] for k in base}
        event = {'event_type': 'quote', 'fields': dict(base, rate_pct=rates[0]),
                 'field_sources': dict(proof, rate_pct=[message['message_id']])}
    elif taking and not guard('CG_NONASSERTIVE').search(raw):
        latest = max(e['_instant'](q) for q in offers)
        if any(q['fields']['tenor'] in tenors and e['_instant'](q) >= latest for q in unusable):
            return None
        available = [q for q in offers if e['_instant'](q) == latest and e['_quote_amount_eligible'](q, amounts[0])]
        if len({q['fields']['rate_pct'] for q in available}) != 1:
            return None
        previous = available[-1]
        event = {'event_type': 'open',
                 'fields': {'tenor': next(iter(tenors)), 'amount_wan': amounts[0],
                            'funding_direction': previous['fields']['funding_direction']},
                 'field_sources': {'funding_direction': previous['field_sources']['funding_direction']['message_ids']}}
    else:
        return None
    out = e['apply_events'](message, state, [event])
    if out.get('processing_status') != 'ok':
        return None
    if event['event_type'] == 'open':
        opened = next((i for i in out['state']['inquiries'] if i.get('created_message_id') == message['message_id']), None)
        if not opened or opened.get('fields', {}).get('rate_pct') != previous['fields']['rate_pct']:
            return None
    if event['event_type'] == 'quote':
        out['state']['pending_question'] = None
    return out


# 单行领价后，每个期限须独立复述同一方向。量型标签不提供可承接的本金。
_FB_SHARED_RATE = re.compile(
    r'\d{1,2}(?:\.\d+)?[ \t]*[%％][ \t]*(?P<side>出借|借出|融出|融入|出|借)[ \t]*(?:'
    + FB_TENOR.pattern + r')(?:(?:[ \t]*[、,，][ \t]*|[ \t]+)(?P=side)[ \t]*(?:'
    + FB_TENOR.pattern + r'))+[ \t]*(?:整量|散量)?[ \t。!！~～]*', re.I)


def fb_market_terms(message, state, e, guard, raw):
    """无在谈询价时区分完整的多期限共用报价和无法归档的后续报息。"""
    if (message.get('reply_snapshot') is not None or any(i.get('status') != 'cancelled' for i in state.get('inquiries', []))
            or guard('CG_NONASSERTIVE').search(raw) or guard('CG_DEAL_NEGATION').search(raw)
            or guard('CG_ANY_INSTRUCTION').search(raw) or guard('CG_ORDINAL').search(raw)
            or guard('CG_THIRD_PARTY').search(raw) or guard('cg_deal_intent')(raw)
            or FB_PAYEE.search(raw) or any(marker in raw for marker in guard('CG_ACCOUNT_MARKERS'))
            or any(name in raw for name in guard('cg_known_accounts')(state))
            or re.search(r'成交|发单|撤|交易员|经办|对手|对方|我方|本方|你|贵司|贵行|这笔|那笔|'
                         r'承接|拿|加量|还价|验券|对券|押|折扣|折算|起量|门槛|单笔|清算|结算|'
                         r'参考|估值|收益率|贴现|历史|昨日|昨天|done|tkn|gvn|bp', raw, re.I)):
        return None
    profile = extract_identity_profile(message, state)
    if has_explicit_own_institution_evidence(raw, profile) or is_external_lookalike(raw, profile):
        return None
    tenors = list(dict.fromkeys(e['_tenor'](t[0]) for t in FB_TENOR.finditer(raw)))
    amounts, rates = e['_amounts'](raw), e['_rates'](raw)
    if (not e['_exact_money_terms'](raw, amounts, rates) or any(e['_quote_limits'](raw).values())
            or len(rates) > 40):
        return None
    direction = e['_direction_from_source'](message, 'sender')
    if len(tenors) >= 2:
        # 先核完整的无量同价报盘。其余多期限行情仍须有一笔明确的共用金额。
        rate_only = not amounts and _FB_SHARED_RATE.fullmatch(raw)
        shared_amount = len(amounts) == 1 and len(FB_AMOUNT.findall(raw)) == 1 and FB_PUBLICATION.search(raw)
        if (not direction or len(tenors) > 40 or len(rates) != 1 or FB_GRADE.search(raw)
                or len(tenors) != len(FB_TENOR.findall(raw)) or not (rate_only or shared_amount)
                or re.search(r'各自|分别|分配|合计|区间|至|以下|以上|含费|另计|各\s*\d|[~～—-]\s*\d', raw)
                or e['_structured_quote_events'](message, state)):
            return None
        fields = {'funding_direction': direction, 'rate_pct': rates[0]}
        if amounts:
            fields['amount_wan'] = amounts[0]
        events = [{'event_type': 'quote', 'fields': dict(fields, tenor=t)} for t in tenors]
        out = e['apply_events'](message, state, events)
        if out.get('processing_status') != 'ok' or len(out['quote_results']) != len(tenors):
            return None
        quotes = out['quote_results']
        first = quotes[0]['quote_id']
        saved = {q['quote_id']: q for q in out['state']['quotes']}
        for q in quotes:
            for item in (q, saved[q['quote_id']]):
                item['publication'] = True
                if q['quote_id'] != first:
                    item['split_from_quote_id'] = first
        out['independent_market'] = True
        return out
    if tenors or amounts:
        return None
    # 无询价、无显式引用且同侧仍有多个期限。仅凭价格相同或历史问过价无法选定某档。
    offers = [q for q in state.get('quotes', []) if q.get('status') not in ('cancelled', 'withdrawn')
              and not q.get('superseded_by_quote_id') and q.get('review_status') != 'needs_clarification'
              and q.get('source_text_complete') is not False and (q.get('fields') or {}).get('tenor')
              and not q.get('condition_evaluation_required') and not q.get('unresolved_quote_conditions')
              and q['fields'].get('rate_pct') is not None and q['fields'].get('funding_direction')
              and all(e['_proof_complete']((q.get('field_sources') or {}).get(k), state)
                      for k in ('funding_direction', 'tenor', 'rate_pct'))]
    if not rates:
        if not direction and offers and FB_PUBLICATION.search(raw):
            candidates = e['_structured_quote_events'](message, state) or []
            if len(candidates) == 1 and not candidates[0]['fields']:
                details = candidates[0]['quote_details']
                if details.get('tags') and not any(v for k, v in details.items() if k not in ('tags', 'additional_conditions')):
                    return fb_fact(message, state, e, 'MARKET_TAGS', market_tags=details['tags'])
        return None
    speaker = [q for q in offers if q.get('sender_id') == message['sender_id']
               and q.get('message_direction') == message['message_direction']
               and (not direction or q['fields']['funding_direction'] == direction)]
    pending = state.get('pending_question') or {}
    asked = state.get('sources', {}).get(pending.get('message_id')) or {}
    # 对侧问过唯一的期限，本方紧接同一档再次明确报息。期限取问句，方向和利率取本句。
    # 同价的其他期限不是本轮报价，禁止用旧库存或押品类别补出账户和数量。
    if (direction and len(rates) == 1 and not state.get('deals') and '\n' not in raw
            and pending.get('question_field') in ('acceptance', 'rate_pct') and not pending.get('target_id')
            and pending.get('message_id') in state.get('seen_message_ids', [])[-16:]
            and asked.get('message_direction') != message.get('message_direction')
            and asked.get('sender_id') != message.get('sender_id')
            and asked.get('source_text_complete') is not False and not e['_privacy_filtered'](asked)
            and len(FB_GRADE.findall(raw)) <= 1 and not re.search(r'分别|多笔|分档|每档|[；;、]|另|上限|下限|只限', raw)
            and not e['_structured_quote_events'](message, state)):
        last = [q for q in speaker if q.get('source_message_id') == state.get('last_message_id')]
        if (len(last) == 1 and last[0]['fields']['rate_pct'] == rates[0] and not last[0].get('min_ticket_wan')
                and last[0].get('quote_id') not in e['_interrupted_quote_refs'](state, message)
                and e['_source_tenors'](asked.get('raw_text') or '') == {last[0]['fields']['tenor']}
                and e['_direction_from_source'](asked, 'sender') == direction):
            fields = dict(tenor=last[0]['fields']['tenor'], funding_direction=direction, rate_pct=rates[0])
            proof = dict(tenor=[pending['message_id']], funding_direction=[message['message_id']],
                         rate_pct=[message['message_id']])
            out = e['apply_events'](message, state, [{'event_type': 'quote', 'fields': fields, 'field_sources': proof}])
            grade = FB_GRADE.search(raw)
            if grade and out.get('processing_status') == 'ok' and len(out.get('quote_results') or []) == 1:
                # 评级限定本轮这一档，不是产品名，不能从上条报价覆盖。
                quote = out['quote_results'][0]
                for q in (quote, *[v for v in out['state']['quotes'] if v.get('quote_id') == quote['quote_id']]):
                    q['fields']['rating_requirement_raw'] = grade[0]
                    q.setdefault('field_sources', {})['rating_requirement_raw'] = {
                        'kind': 'explicit', 'message_ids': [message['message_id']], 'evidence_complete': True}
            return out
    if len({q['fields']['tenor'] for q in speaker}) < 2:
        return None
    if ((pending and not asked) or asked.get('source_text_complete') is False or e['_privacy_filtered'](asked)
            or pending.get('target_id') or e['_source_tenors'](asked.get('raw_text') or '')
            or any(asked.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id'))):
        return None
    # 上轮可能未识别成问价。当前明示报息或重复同侧在报的价格，仍有展示依据，不能据此反推期限。
    asked_price = pending.get('question_field') == 'rate_pct' and pending.get('asked_by') != message['message_direction']
    if (not asked_price and not re.search(r'报价|价格|利率|年化|点位|[%％]', raw)
            and not any(q['fields']['rate_pct'] in rates for q in speaker)):
        return None
    grades = FB_GRADE.findall(raw)
    if len(grades) > 1 or (grades and len(rates) > 1):
        return None
    rows = []
    for rate in rates:
        fields = {'rate_pct': rate}
        if direction:
            fields['funding_direction'] = direction
        if grades:
            fields['rating_requirement_raw'] = grades[0]
        evidence = {key: {'kind': 'explicit', 'message_ids': [message['message_id']]} for key in fields}
        rows.append({'intent': '行情', 'fields': fields, 'field_sources': evidence})
    return fb_fact(message, state, e, 'UNBOUND_MARKET_RATE', rows, '报价未明确对应期限，请核对')


def _fb_availability_direction(message, e, guard):
    """判断是否只在问对侧的资金供需，允许同轮连续问有无、能否出资。"""
    raw = guard('cg_strip_broker')(message.get('raw_text') or '')
    if (e['_rates'](raw) or not re.search(r'有没有|有无|能否|是否|出不出|借不借|吗|么|[?？]', raw)
            or guard('CG_CONDITION').search(raw) or guard('CG_NEGATED').search(raw)
            or guard('CG_ANY_INSTRUCTION').search(raw) or guard('CG_THIRD_PARTY').search(raw)):
        return None
    words = FB_AMOUNT.sub('', FB_TENOR.sub('', raw))
    if (guard('CG_ORDINAL').search(words) or guard('cg_deal_intent')(words)
            or any(marker in words for marker in guard('CG_ACCOUNT_MARKERS'))
            or re.search(r'我|本方|别人|对方|对手|哪家|交易员|发单|押|券|担保|折扣|评级|'
                         r'利率|价格|报价|费率|清算|结算|成交|撤|改|换|不用|不要|不再|[0-9%％]', words)):
        return None
    actions = re.findall(r'借出|出借|融出|融入|借|出', words)
    lenders = {verb in ('借出', '出借', '融出', '出') for verb in actions}
    if len(lenders) != 1:
        return None
    return '出' if next(iter(lenders)) == (message['message_direction'] == 'received') else '借'


def fb_counter_request(message, state, e, guard, raw):
    """只有前一轮对手报价能唯一确定方向和期限，才把简写还价建为待补询价。"""
    if (state.get('inquiries') or state.get('deals') or message.get('conversation_type') == 'group'
            or message.get('reply_snapshot') is not None or not state.get('quotes')
            or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id'))
            or message.get('source_text_complete') is False
            or not re.match(r'^\s*\d{2,3}\s*(?:来|给我)', raw)
            or re.search(r'[\r\n]|不(?:要|来|借|出|给|行|收)|撤|取消|算了|改|换|成交|done|tkn|gvn', raw, re.I)
            or guard('CG_CONDITION').search(raw) or guard('CG_NEGATED').search(raw)
            or e['_amounts'](raw) or e['_rates'](raw) or e['_source_tenors'](raw)):
        return None
    mids = state.get('seen_message_ids') or []
    if not mids:
        return None
    mid = mids[-1]
    previous = (state.get('sources') or {}).get(mid) or {}
    if (not previous or previous.get('source_text_complete') is False or e['_privacy_filtered'](previous)
            or previous.get('message_direction') == message.get('message_direction')
            or previous.get('sender_id') == message.get('sender_id')
            or previous.get('conversation_id') != message.get('conversation_id')
            or previous.get('source_account_id') != message.get('source_account_id')
            or e['_date'](previous) != state.get('business_date') or e['_instant'](previous) > e['_instant'](message)):
        return None
    rows = [q['fields'] for q in state['quotes'] if q.get('source_message_id') == mid
            and q.get('status') not in ('cancelled', 'withdrawn') and not q.get('superseded_by_quote_id')
            and q.get('review_status') != 'needs_clarification' and q.get('source_text_complete') is not False
            and q['fields'].get('rate_pct') is not None]
    pairs = {(f.get('funding_direction'), f.get('tenor')) for f in rows}
    if len(pairs) != 1:
        return None
    direction, tenor = pairs.pop()
    if not direction or not tenor:
        return None
    # 议价数字不表示已接受任一报价。只继承有原文依据的共同要素。
    event = {'event_type': 'open', 'fields': {'funding_direction': direction, 'tenor': tenor},
             'field_sources': {'funding_direction': [mid], 'tenor': [mid]}}
    out = e['apply_events'](message, state, [event])
    active = out.get('current_results') or []
    if (out.get('processing_status') == 'ok' and len(active) == 1
            and active[0].get('price_under_negotiation') and active[0].get('status') == 'draft'):
        return out
    return None


def _fb_source_leg_direction(source, tenor, e, state):
    """单向行情直接取整句方向；双向多行行情按命中期限的唯一行核对方向。"""
    direct = e['_direction_from_source'](source, 'sender')
    if direct:
        return direct
    raw = source.get('raw_text') or ''
    splitter = e.get('funding_lines')
    lines = splitter(raw) if callable(splitter) else [ln.strip() for ln in raw.splitlines() if ln.strip()]
    matched_dirs = set()
    for line in lines:
        if tenor not in e['_source_tenors'](line):
            continue
        row = {**source, 'raw_text': line}
        subj = _fb_dir_subject(line, source, state)
        d = e['_direction_from_source'](row, subj)
        if not d:
            return None
        matched_dirs.add(d)
    return next(iter(matched_dirs)) if len(matched_dirs) == 1 else None


def fb_offer_selection(message, state, e, guard, raw):
    """无显式引用时，单档问句可为同一人的后续承量提供选档证据，不能拿多档原文任选一期。"""
    if (not state.get('quotes') or state.get('inquiries') or state.get('deals')
            or message.get('reply_snapshot') is not None):
        return None
    spoken_terms = e['_source_tenors'](raw)
    amounts = e['_amounts'](raw)
    asked_direction = _fb_availability_direction(message, e, guard)
    question = next(iter(spoken_terms)) if asked_direction and len(spoken_terms) == 1 and not amounts else None
    amount_request = re.fullmatch(
        r'\s*(?:\d{2,3}\s*)?(?:我(?:们)?\s*)?(?:来|拿|要|给我|接|收)\s*'
        r'\d+(?:\.\d+)?\s*(?:kw|[kwe]|亿元|万元|亿|万|元)\s*[,，]?\s*'
        r'(?:能否|行不行|可以不|可不可以|行吗|可以吗|好吗|行不|吗|么|吧)?[?？~～!！。\s]*', raw, re.I)
    if not question and (spoken_terms or not (amount_request or asked_direction)):
        return None
    quotes = [q for q in state['quotes'] if q.get('message_direction') != message['message_direction']
              and q.get('sender_id') != message.get('sender_id') and q.get('fields', {}).get('tenor')]
    if len({q['fields']['tenor'] for q in quotes}) < 2:
        return None
    sources = state.get('sources') or {}
    mids = (state.get('seen_message_ids') or [])[-16:]
    amount = None
    selection = None
    counterparties = set()
    if not question:
        if len(amounts) != 1 or not e['_exact_money_terms'](raw, amounts):
            return None
        amount = amounts[0]
        # 问量、问价会覆盖 pending_question。按最近一条涉及期限的已接纳消息恢复选择。
        for mid in reversed(mids):
            source = sources.get(mid)
            if (not source or source.get('source_text_complete') is False or e['_privacy_filtered'](source)
                    or source.get('conversation_id') != message.get('conversation_id')
                    or source.get('source_account_id') != message.get('source_account_id')
                    or e['_instant'](source) > e['_instant'](message)
                    or e['_date'](source) != state.get('business_date')
                    or any(source.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id'))
                    or (source.get('message_direction') == message['message_direction']
                        and source.get('sender_id') != message.get('sender_id'))):
                break
            if source.get('message_direction') != message['message_direction']:
                counterparties.add(source.get('sender_id'))
            prior = source.get('raw_text') or ''
            terms = e['_source_tenors'](prior)
            if not terms:
                if FB_OFFER_INTERRUPTED.search(prior) or guard('CG_NEGATED').search(prior):
                    break
                continue
            if (source.get('sender_id') == message['sender_id'] and source.get('message_direction') == message['message_direction']
                    and len(terms) == 1 and not e['_amounts'](source['raw_text'])
                    and _fb_availability_direction(source, e, guard)):
                question = next(iter(terms))
                selection = mid
            break
    candidates = [q for q in quotes if q['fields']['tenor'] == question
                  and q.get('status') not in ('cancelled', 'withdrawn') and not q.get('superseded_by_quote_id')]
    # 单档选择发生之后的报息不代表另一份最初可选档。简写还价只从原档承接期限与方向；
    # 利率仍待对侧明确确认，原档后来撤回、被取代或存在未解条件时不承接。
    negotiating = bool(selection and re.match(r'^\s*\d{2,3}\s*(?:来|给我)', raw))
    if negotiating:
        before_choice = set(mids[:mids.index(selection)])
        closed = e['_interrupted_quote_refs'](state, message)
        candidates = [q for q in candidates if q.get('source_message_id') in before_choice
                      and q.get('quote_id') not in closed and not q.get('unresolved_quote_conditions')
                      and not q.get('condition_evaluation_required')]
    if len(candidates) == 1:
        q = candidates[0]
        origin = q.get('source_message_id')
        source = sources.get(origin) or {}
        selector = sources.get(selection) if selection else message
        f = q['fields']
        if (origin in mids and (not selection or mids.index(origin) < mids.index(selection))
                and source.get('sender_id') == q.get('sender_id')
                and not counterparties - {q.get('sender_id')}
                and source.get('message_direction') == q.get('message_direction')
                and source.get('source_text_complete') is not False and not e['_privacy_filtered'](source)
                and e['_date'](source) == state.get('business_date') and e['_instant'](source) <= e['_instant'](selector)
                and f.get('funding_direction') in ('借', '出') and f.get('rate_pct') is not None
                and q.get('source_text_complete') is not False and q.get('review_status') != 'needs_clarification'
                and e['_quote_amount_eligible'](q, amount)
                and all(e['_proof_complete']((q.get('field_sources') or {}).get(k), state)
                        for k in ('funding_direction', 'tenor', 'rate_pct'))
                and _fb_availability_direction(selector, e, guard) == f['funding_direction']
                and (not asked_direction or asked_direction == f['funding_direction'])
                and _fb_source_leg_direction(source, question, e, state) == f['funding_direction']
                and question in e['_source_tenors'](source.get('raw_text') or '')):
            if amount is None:
                return e['apply_events'](message, state, [{'event_type': 'question', 'question_field': 'acceptance'}])
            fields = {'tenor': question, 'funding_direction': f['funding_direction'], 'amount_wan': amount}
            evidence = {'tenor': [selection, origin], 'funding_direction': [origin], 'amount_wan': [message['message_id']]}
            out = e['apply_events'](message, state, [{'event_type': 'open', 'fields': fields, 'field_sources': evidence}])
            if out.get('processing_status') == 'ok' and out.get('current_results'):
                out['targets_reconciled'] = True
            return out
    if amount is not None:
        return fb_fact(message, state, e, 'UNBOUND_AMOUNT', [{'intent': '询价', 'fields': {'amount_wan': amount}}],
                       '未明确承接哪笔询价，请核对方向与期限')
    return None


def _fb_open_amount_request(item, state, e, guard):
    """只允许本方接续对手刚发出的未拍板问量。补对手户不改变该问量的来源。"""
    proof = (item.get('field_sources') or {}).get('amount_wan') or {}
    mids = proof.get('message_ids') or []
    if len(mids) != 1 or not e['_proof_complete'](proof, state):
        return False
    mid = mids[0]
    sources = state.get('sources') or {}
    original = sources.get(mid) or {}
    text = original.get('raw_text') or ''
    if (mid != item.get('created_message_id') or original.get('message_direction') != 'received'
            or original.get('sender_id') != item.get('counterparty_sender_id')
            or original.get('source_text_complete') is False or e['_privacy_filtered'](original)
            or not guard('CG_PROPOSAL_QUESTION').search(text)
            or guard('CG_CONDITION').search(text) or guard('CG_NEGATED').search(text)
            or e['_amounts'](text) != [item['fields']['amount_wan']]):
        return False
    # 问句必须问的是该数量，不得借末尾对账户、时间等另一要素的追问，改动已确定金额。
    if (guard('CG_KEEP').search(text) or re.search(r'已定|定了|不变|不改|锁定|确定|确认|固定|敲定|谈妥|就按|照旧', text)):
        return False
    parts = [x for x in re.split(r'[\n，,。；;！!]', text) if x.strip()]
    if not parts or e['_amounts'](parts[-1]) != [item['fields']['amount_wan']]:
        return False
    order = state.get('seen_message_ids') or []
    if mid not in order:
        return False
    account_proof = (item.get('field_sources') or {}).get('counterparty_account_raw') or {}
    for other in order[order.index(mid) + 1:]:
        source = sources.get(other) or {}
        if not source or source.get('source_text_complete') is False or e['_privacy_filtered'](source):
            return False
        if (other in (account_proof.get('message_ids') or []) and source.get('sender_id') == original.get('sender_id')
                and source.get('message_direction') == 'received'):
            account = item['fields'].get('counterparty_account_raw')
            clause = guard('cg_strip_broker')(source.get('raw_text') or '').strip()
            if not account or not re.fullmatch(
                    r'(?:我方|本方|对手方|对方|我们)?(?:账户|户名|户|发给|发到|发)?[：:\s]*'
                    + re.escape(account) + r'\s*(?:借出|出借|融出|融入|借|出)?(?:的|哈|哦|呀|吧|了)?[。！!~～\s]*',
                    clause):
                return False
            continue
        # 简短的非业务占位不影响补户。改口、确认或任何新要素都中断原问量。
        rest = guard('cg_strip_broker')(source.get('raw_text') or '').strip()
        if (len(rest) > 1 or guard('CG_NUMERIC').search(rest) or guard('CG_DEAL_NEGATION').search(rest)
                or guard('cg_is_ack')(rest) or guard('cg_deal_intent')(rest)
                or guard('CG_ANY_INSTRUCTION').search(rest) or e['_direction_from_source'](source, 'sender')
                or re.search(r'停|等|算|否|改|撤|别|免', rest)):
            return False
    return True


def _fb_terms_identity(raw, account, trader):
    """两项身份必须各自完整出现，剩余部分只能是单档要素及标签。"""
    if (account == trader or raw.count(account) != 1 or account + trader in raw
            or trader + account in raw):
        return False
    left = raw.replace(account, ' ', 1)
    if left.count(trader) != 1:
        return False
    left = left.replace(trader, ' ', 1)
    if len(_FB_DIR_VERB_RE.findall(left)) > 1:
        return False
    left = FB_TENOR.sub(' ', left)
    left = FB_AMOUNT.sub(' ', left)
    left = re.sub(r'(?<![\w.])\d+(?:\.\d+)?\s*[%％]?(?![\w.])', ' ', left)
    left = re.sub(r'本方|我方|借入|借出|融入|融出|交易员|经办|账户|户名|产品|发给|发到|发|'
                  r'期限|金额|利率|价格|质押|押券|信用|押|压|券|转|款|今天|整量|散量|资金|借|出', ' ', left)
    return re.search(r'\w', left) is None


_FB_NON_TRUST_EXTERNAL_KW = ('财务公司', '金融租赁', '农商行', '城商行', '农信社', '消费金融', '投行')
_FB_TRUST_CHANNEL_PRODUCT_RE = re.compile(r'信托.+?(?:[0-9一二三四五六七八九十]+(?:号|期)|计划|专户|集合|单一|组合)')
_FB_TRADER_FORBID_RE = re.compile(
    r'隔夜|借|出|融|回购|押|压|券|债|利率|价格|金额|期限|本金|整量|散量|今天|明天|发|户|号|计划|产品|信托|银行|证券|基金|理财|'
    r'对户|还钱|置顶|通过|打折|折算|宽松|早还|上清|中债|存单|非银|谢谢|麻烦|好的|好滴|好哒|好嘞|可以|行吗|行吧|行不|辛苦|感谢|多谢|'
    r'信用|到期|续作|续做|滚动|平价|加点|减点|换券|限制|左右|上下|以上|以下|起量|单笔|可拆|质押|买断|匿名|直连|线上|线下|'
    r'后台|前台|收到|明白|取整|清算|结算|交割|交收|成交|确认|撤销|撤单|取消|作废|国股|城投|二永|次永|永续|公募|私募|自营|资管|专户|'
    r'保险|财务|期货|租赁|机构|对手|对方|本方|我方|贵司|贵行|你们|我们|老板|老师|经理|朋友|没问题|没毛病|不要|不用|不能|不行|没法|'
    r'待定|暂缓|合计|总计|一共|总共|全部|所有|其余|其他|剩下|剩余|同上|照旧|不变|原价|沿用|稍等|等下|等等|劳驾|拜托'
)


def _fb_is_blocked_our_account(account, profile):
    """Tier-0 外部同业机构/近邻/持牌外部主体及裸信托公司禁止写入 our_account_raw。"""
    tier = classify_institution_tier(account, profile)
    if tier >= 1:
        return False
    ext_fn = globals().get('am_explicitly_external')
    if ext_fn is None:
        from huaxia.context_amendments import am_explicitly_external as ext_fn
    if not ext_fn(account, profile):
        return False
    # 本方发出的逆回购受托通道产品（如“中粮信托未央5号”“中粮信托智睿6号”）允许作为本方户，
    # 但外部同业理财/银行/券商/基金/近邻/裸信托公司一律禁止。
    if (_fb_is_explicit_external_subject(account, profile)
            or any(tok in account for tok in _FB_NON_TRUST_EXTERNAL_KW)
            or not _FB_TRUST_CHANNEL_PRODUCT_RE.search(account)):
        return True
    return False


def _fb_lender_answer(raw, message, state, item, e, guard):
    """对手明确回复待答的出资户。联系人必须独立出现，附带金额已由调用者核成原值。"""
    pending = state.get('pending_question') or {}
    if (pending.get('target_id') != item['inquiry_id'] or pending.get('question_field') != 'counterparty_account_raw'
            or pending.get('asked_by') != 'sent' or guard('cg_deal_intent')(raw)
            or guard('CG_NEGATED').search(raw) or guard('CG_CONDITION').search(raw)
            or re.search(r'改|换|增|减|追加|撤|清空|取消|再发|另发|不要|不发|先别|成交|确认成交|分笔|分户|余额|剩余|面额|押券|折扣|定金|合计', raw)):
        return None
    body = FB_AMOUNT.sub(' ', raw)
    payees = list(FB_PAYEE.finditer(body))
    if len(payees) != 1 or not fb_valid_payee(payees[0]):
        return None
    account = payees[0][1]
    if (guard('cg_account_slot')(account, message, item['fields']['funding_direction']) != 'counterparty_account_raw'
            or raw.count(account) != 1 or not e['_exact_money_terms'](raw, [item['fields']['amount_wan']], [])):
        return None
    rest = body[:payees[0].start()] + ' ' + body[payees[0].end():]
    if (re.search(r'银行|券商|理财|信托|基金|资管|证券|产品|计划|专户|开户|付款|收款|借入|出借|融入|融出|回购', rest)
            or any(name in rest for name in guard('cg_known_accounts')(state))):
        return None
    words = re.split(r'[\s，,；;：:、。/()（）\-]+', rest)
    traders = [word for word in words if re.fullmatch(r'[\u4e00-\u9fff]{2,4}', word)
               and not _FB_TRADER_FORBID_RE.search(word) and not guard('cg_is_ack')(word)
               and not guard('cg_is_decoration')(word)
               and word not in ('帮忙', '交易员', '经办', '经办人', '联系人', '劳烦', '请问', '待定', '转告', '先发')]
    if len(traders) != 1 or traders[0] in account or raw.count(traders[0]) != 1:
        return None
    return account, traders[0]


def fb_account_terms(message, state, e, guard, raw, item, active, amounts, tenors):
    """本方报出账户、交易员及唯一档完整要素时，补上同一在谈草稿询价（与 fb_restated_draft 同口径）。"""
    fields = item['fields']
    if (message.get('message_direction') == 'received' and fields.get('our_account_raw')
            and fields.get('funding_direction') == '借' and not fields.get('counterparty_account_raw')
            and not fields.get('counterparty_trader_raw') and fields.get('tenor') and fields.get('rate_pct') is not None
            and len(amounts) == 1 and fields.get('amount_wan') in amounts and not tenors and not e['_rates'](raw)
            and guard('cg_bound_participant')(item, message)
            and not re.search(r'调整|改|加|减|另|继续|撤|换|如果|要是|[?？]|[+＋－]|(?:暂|不|没|再|新)(?:发|要|借|出)', raw)):
        # 非相邻补户只能复述原金额，来方为出资人，剩余两个身份词独立且没有其他业务动作。
        body, n = FB_AMOUNT.subn(' ', raw)
        pair = re.fullmatch(r'[\s，,；;]*(?:金额|本金)?[\s，,；;：:]*(?:发给?|出资方|户名|账户|产品户)?'
                            r'[\s：:]*([\w（）()—－-]{2,60})[\s，,；;]+(?:交易员|经办人?)?[\s：:]*'
                            r'([\u4e00-\u9fff]{2,4})[\s。！!，,；;]*', body)
        names = pair.groups() if pair else _fb_lender_answer(raw, message, state, item, e, guard)
        if names and n == 1:
            account, trader = names
            if (account != fields['our_account_raw'] and guard('cg_account_shape_ok')(account, state)
                    and classify_institution_tier(account, extract_identity_profile(message, state)) == 0
                    and not _FB_TRADER_FORBID_RE.search(trader) and not guard('cg_is_ack')(trader)
                    and not re.search(r'借|融入|我方|本方|利率|期限|成交|要|等|转告|其中|仅限|账户编号', account)
                    and re.search(r'基金|信托|理财|银行|资管|证券|保险|专户|计划|组合|\d+号', account)
                    and all(i is item or (i.get('fields') or {}).get('counterparty_account_raw') != account for i in active)):
                return {'counterparty_account_raw': account, 'counterparty_trader_raw': trader}
    if (message.get('message_direction') != 'sent' or fields.get('our_account_raw')
            or not fields.get('funding_direction')
            or guard('CG_ANY_INSTRUCTION').search(raw) or guard('CG_ACCOUNT_QUESTION').search(raw)
            or re.search(r'改|另|再(?:来|借|出)|增加|续做|新单|成交|撤回|作废|取消', raw)
            or len(amounts) != 1 or len(tenors) != 1 or fields.get('tenor') not in tenors):
        return None
    direction = e['_direction_from_source'](message, 'sender')
    rates = e['_rates'](raw)
    if ((direction and direction != fields['funding_direction']) or len(rates) != 1
            or fields.get('rate_pct') not in rates or not e['_exact_money_terms'](raw, amounts, rates)):
        return None
    amount = next(iter(amounts))
    names = set()
    if fields.get('counterparty_account_raw'):
        for row in active:
            known = row.get('fields') or {}
            account = known.get('our_account_raw')
            trader = known.get('our_trader_raw')
            if not account or not trader or account not in raw or trader not in raw:
                continue
            if all(known.get(k) == fields.get(k) for k in ('funding_direction', 'tenor', 'rate_pct')) and known.get('amount_wan') == amount:
                return None
            names.add((account, trader))
    restated_mode = False
    if len(names) == 1:
        account, trader = names.pop()
    elif (not names and len(active) == 1 and not item.get('price_under_negotiation')
            and guard('cg_lender_slot')(fields.get('funding_direction')) == 'our_account_raw'):
        payees = FB_PAYEE.findall(raw)
        if len(payees) != 1 or not guard('cg_account_shape_ok')(payees[0], state):
            return None
        account = payees[0]
        profile = extract_identity_profile(message, state)
        if _fb_is_blocked_our_account(account, profile):
            return None
        pos = raw.find(account)
        m_tr = re.match(r'\s+([\u4e00-\u9fff]{2,4})(?=$|[\s，,。；;\d])', raw[pos + len(account):]) if pos >= 0 else None
        if not m_tr:
            return None
        trader = m_tr.group(1)
        if _FB_TRADER_FORBID_RE.search(trader) or guard('cg_is_ack')(trader) or guard('cg_is_decoration')(trader):
            return None
        restated_mode = True
    else:
        return None
    if (fields.get('our_trader_raw') not in (None, '', trader) or account == fields.get('counterparty_account_raw')
            or any(other in raw and other not in (account, fields.get('counterparty_account_raw'))
                   and other not in account for other in guard('cg_known_accounts')(state))):
        return None
    if not _fb_terms_identity(raw, account, trader):
        return None
    if fields.get('amount_wan') not in (None, amount) and not _fb_open_amount_request(item, state, e, guard):
        return {}
    if restated_mode:
        return {
            'our_account_raw': account, 'our_trader_raw': trader,
            'tenor': fields['tenor'], 'amount_wan': amount, 'rate_pct': fields['rate_pct'],
        }
    return {'amount_wan': amount, 'our_account_raw': account, 'our_trader_raw': trader}


def fb_paired_account_update(event, message, state, e, guard):
    """多档回传只从目标行核实来方户。模型对方向的建议不能把本方收款户改成对手户。"""
    if (event.get('event_type') != 'update' or message.get('message_direction') != 'received'
            or message.get('conversation_type') == 'group' or message.get('source_text_complete') is False
            or not event.get('target_id') or event.get('amount_delta_wan') or event.get('resolve_issues')
            or event.get('clear_fields') or any(message.get(k) for k in (
                'reply_to_message_id', 'target_quote_id', 'reply_reference', 'reply_snapshot', 'target_ordinal'))):
        return event
    raw = message.get('raw_text') or ''
    if (not 2 <= len(FB_PAYEE.findall(raw)) <= 40 or guard('CG_NEW_ORDER').search(raw)
            or guard('CG_NONASSERTIVE').search(raw) or guard('CG_THIRD_PARTY').search(raw)
            or guard('CG_DEAL_DOCUMENT').search(raw) or FB_ACTION.search(raw) or FB_BROADCAST.search(raw)):
        return event
    candidates = [i for i in state.get('inquiries', []) if i.get('status') == 'confirmed'
                  and not i.get('issues') and i.get('review_status') != 'needs_clarification'
                  and i.get('inquiry_id') not in (state.get('blocked_inquiries') or {})
                  and i.get('counterparty_sender_id') in (None, message.get('sender_id'))]
    target = next((i for i in candidates if i['inquiry_id'] == event['target_id']), None)
    if not target:
        if any(i.get('inquiry_id') == event['target_id'] and i.get('status') == 'draft'
               for i in state.get('inquiries') or []):
            return event
        raise ValueError('SOURCE_ID_INVALID')
    active_deals = [
        x for x in (state.get('deals') or [])
        if isinstance(x, dict)
        and x.get('inquiry_id') == event['target_id']
        and str(x.get('status') or '').strip().lower() not in ('cancelled', 'withdrawn', 'voided', 'rejected')
    ]
    # 撤销/作废/拒绝成交不阻塞；默认 confirmed_or_oral 下已生成的 terms_confirmed 成交
    # 若尚未填对手户（counterparty_account_raw 为空），允许按唯一行回填并同步更新询价与成交。
    if any(str(x.get('confirmation_stage') or '').strip().lower() != 'terms_confirmed' for x in active_deals):
        raise ValueError('SOURCE_ID_INVALID')
    f = target['fields']
    payee = f.get('our_account_raw')
    proposed = event.get('fields') or {}
    # 不能在行核对失败后把整段作为证据继续修改已确认询价。
    if (not payee or not (proposed.get('our_account_raw') or proposed.get('counterparty_account_raw'))
            or any(v not in (None, f.get(k)) for k, v in proposed.items()
                   if k not in ('our_account_raw', 'counterparty_account_raw', 'funding_direction'))):
        raise ValueError('SOURCE_ID_INVALID')
    matches = [line for line in raw.splitlines() if FB_PAYEE.findall(line) == [payee]]
    if len(matches) != 1:
        raise ValueError('SOURCE_ID_INVALID')
    line = matches[0]
    other = fb_account(line, state, guard)
    part = dict(message, raw_text=line)
    direction = e['_direction_from_source'](part, 'sender')
    amounts = list(FB_AMOUNT.finditer(line))
    if (not other or other == payee or len(amounts) != 1 or not direction
            or guard('cg_account_slot')(other, part, direction) != 'counterparty_account_raw'
            or guard('cg_account_slot')(payee, part, direction) != 'our_account_raw'
            or any(proposed.get(k) not in (None, payee, other) for k in ('our_account_raw', 'counterparty_account_raw'))):
        raise ValueError('SOURCE_ID_INVALID')
    values = e['_amounts'](amounts[0][0])
    tenors = e['_source_tenors'](line)
    rates = e['_rates'](line)
    linked = [i['inquiry_id'] for i in candidates if i['fields'].get('our_account_raw') == payee
              and i['fields'].get('funding_direction') == direction
              and values == [i['fields'].get('amount_wan')] and set(tenors) == {i['fields'].get('tenor')}
              and (not rates or rates == [i['fields'].get('rate_pct')])]
    if (linked != [event['target_id']]
            or f.get('counterparty_account_raw') not in (None, '', other)
            or any(str((x.get('fields') or {}).get('counterparty_account_raw') or '').strip() not in ('', other)
                   for x in active_deals)):
        raise ValueError('SOURCE_ID_INVALID')
    return {'event_type': 'update', 'target_id': event['target_id'],
            'fields': {'counterparty_account_raw': other},
            'field_sources': {'counterparty_account_raw': [message['message_id']]}}


def fb_restated_draft(event, message, state, e, guard):
    """在谈询价补户时按原文补同一组字段来源，不能因模型复述字段多少而改变价量依据。"""
    if (event.get('event_type') not in ('open', 'update') or message.get('message_direction') != 'sent'
            or message.get('source_text_complete') is False or message.get('conversation_type') == 'group'
            or any(message.get(k) for k in ('reply_to_message_id', 'target_quote_id', 'target_ordinal', 'reply_reference', 'reply_snapshot'))
            or event.get('clear_fields') or event.get('amount_delta_wan') or event.get('resolve_issues')):
        return event
    active = [i for i in state.get('inquiries', []) if i.get('status') != 'cancelled']
    if len(active) != 1:
        return event
    item = active[0]
    fields = item.get('fields') or {}
    proposed = event.get('fields') or {}
    account, trader = proposed.get('our_account_raw'), proposed.get('our_trader_raw')
    raw = guard('cg_strip_broker')(message.get('raw_text') or '')
    spoken_direction = e['_direction_from_source'](message, 'sender')
    if ((spoken_direction and spoken_direction != fields.get('funding_direction'))
            or item.get('review_status') == 'needs_clarification'
            or item.get('status') != 'draft' or item.get('issues') or item.get('price_under_negotiation')
            or item.get('inquiry_id') in (state.get('blocked_inquiries') or {})
            or fields.get('our_account_raw') or event.get('target_id') not in (None, '', item['inquiry_id'])
            or (event['event_type'] == 'open' and item.get('updated_message_id') != state.get('last_message_id'))
            or any(k.get('inquiry_id') == item['inquiry_id'] for k in state.get('deals', []))
            or not account or not trader or fields.get('our_trader_raw') not in (None, '', trader)
            or guard('cg_lender_slot')(fields.get('funding_direction')) != 'our_account_raw'
            or not guard('cg_account_shape_ok')(account, state) or FB_PAYEE.findall(raw) != [account]
            or not _fb_terms_identity(raw, account, trader) or guard('CG_NONASSERTIVE').search(raw)
            or guard('CG_ANY_INSTRUCTION').search(raw) or guard('CG_NEW_ORDER').search(raw)
            or guard('CG_THIRD_PARTY').search(raw) or '\n' in raw):
        return event
    terms = ('tenor', 'funding_direction', 'amount_wan', 'rate_pct')
    required = terms if event['event_type'] == 'open' else ('amount_wan', 'rate_pct')
    if event['event_type'] == 'update' and 'rate_pct' not in proposed:
        # 补户时模型可能省略与前档相同的利率。必须由本轮完整报息加强依据，不能由单独报量触发。
        proof = (item.get('field_sources') or {}).get('rate_pct') or {}
        if (proof.get('kind') != 'matched_quote' or not proof.get('quote_id')
                or not e['_proof_complete'](proof, state) or not re.search(r'\d+(?:\.\d+)?\s*[%％]', raw)
                or guard('CG_NEGATED').search(raw) or not e['_exact_money_terms'](
                    raw, e['_amounts'](raw), e['_rates'](raw))):
            return event
        matches = [q for q in state.get('quotes') or [] if q.get('quote_id') == proof['quote_id']
                   and q.get('source_message_id') in proof['message_ids'] and q.get('source_text_complete') is not False
                   and q.get('status') not in ('cancelled', 'withdrawn') and not q.get('superseded_by_quote_id')
                   and all((q.get('fields') or {}).get(k) == fields.get(k)
                           for k in ('tenor', 'funding_direction', 'rate_pct'))]
        if len(matches) != 1 or proof['quote_id'] in e['_interrupted_quote_refs'](state, message):
            return event
        required = ('amount_wan',)
    if (any(fields.get(k) is None or (k in proposed and fields[k] != proposed.get(k)) for k in terms)
            or any(proposed.get(k) is None for k in required)
            or set(proposed) - set(terms) - {'our_account_raw', 'our_trader_raw'}
            or e['_amounts'](raw) != [fields['amount_wan']] or e['_rates'](raw) != [fields['rate_pct']]
            or set(e['_source_tenors'](raw)) != {fields['tenor']}):
        return event
    patch = {'our_account_raw': account, 'our_trader_raw': trader,
             'tenor': fields['tenor'], 'amount_wan': fields['amount_wan'], 'rate_pct': fields['rate_pct']}
    return {'event_type': 'update', 'target_id': item['inquiry_id'], 'fields': patch,
            'field_sources': {k: [message['message_id']] for k in patch}}


def fb_draft_supplement(message, state, e, guard, raw):
    """只补足能唯一归属的在谈空字段。不改已成交或已确认记录。"""
    if (message.get('conversation_type') == 'group' or message.get('source_text_complete') is False
            or message.get('reply_snapshot') is not None or '\n' in raw
            or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal'))
            or guard('CG_NONASSERTIVE').search(raw) or guard('CG_NEW_ORDER').search(raw)
            or guard('CG_THIRD_PARTY').search(raw) or guard('CG_ORDINAL').search(raw)
            or guard('CG_KEEP').search(raw)
            or re.search(r'新单|新开|另|再(?:来|做|借|出|开)|继续|续做|加一笔|^(?:不|别|没|未|不要|无需|勿|拒绝|并非|不是)', raw)):
        return None
    active = [i for i in state.get('inquiries') or [] if i.get('status') != 'cancelled']
    drafts = [i for i in active if i.get('status') == 'draft']
    if len(drafts) != 1:
        return None
    item = drafts[0]
    iid = item['inquiry_id']
    if (item.get('issues') or item.get('review_status') == 'needs_clarification'
            or iid in (state.get('blocked_inquiries') or {}) or state.get('focus_id') != iid
            or any(deal.get('inquiry_id') == iid for deal in state.get('deals') or [])):
        return None
    f = item['fields']
    rates, amounts, tenors = e['_rates'](raw), e['_amounts'](raw), e['_source_tenors'](raw)
    if (message.get('message_direction') == 'received' and f.get('our_account_raw')
            and f['our_account_raw'] in raw and not f.get('counterparty_account_raw')
            and re.search(r'交易员|经办人?', raw) and not re.search(r'借|出|改|转|回购|本方|对方', raw)
            and len(amounts) == 1 and f.get('amount_wan') in amounts and not rates and not tenors):
        return fb_fact(message, state, e, 'ACCOUNT_ROLE_CONFLICT', warning='来方补户与本方户名相同，请核对产品归属')
    if amounts or tenors:
        patch = fb_account_terms(message, state, e, guard, raw, item, active, amounts, tenors)
        if patch is None:
            return None
        if not patch:
            return fb_fact(message, state, e, 'DRAFT_QUANTITY_CONFLICT', warning='原询价已有金额，请明确改量或另开询价')
    elif rates:
        field = guard('CG_FIELD').search(raw)
        plain_rate_decl = bool(re.fullmatch(
            r'(?:(?:今天|今日)?(?:这笔|本笔|那笔)?\s*)?(?:年化?利率|利率|价格|报价)\s*(?:为|是|[:：])?\s*\d+(?:\.\d+)?\s*[%％]?[。！!~～]*',
            raw,
        ))
        if (len(active) != 1 or len(rates) != 1 or f.get('rate_pct') is not None
                or not field or field.lastgroup != 'rate'
                or not (guard('CG_INSTRUCTION').search(raw) or plain_rate_decl)
                or not e['_exact_money_terms'](raw, (), rates)
                or re.search(r'上调|下调|上浮|下浮|加|减|升|涨|降|[+\-＋－]|bp|撤|取消|换券|作废', raw, re.I)):
            return None
        patch = {'rate_pct': next(iter(rates))}
    else:
        previous = (state.get('sources') or {}).get(state.get('last_message_id')) or {}
        if (not previous or previous.get('message_id') != item.get('updated_message_id')
                or previous.get('sender_id') != message.get('sender_id')
                or previous.get('message_direction') != message.get('message_direction')
                or not f.get('tenor') or f.get('amount_wan') is None
                or guard('CG_ANY_INSTRUCTION').search(raw) or guard('CG_ACCOUNT_QUESTION').search(raw)
                or e['_direction_from_source'](message, 'sender') != f.get('funding_direction')):
            return None
        account = fb_account(raw, state, guard)
        slot = guard('cg_account_slot')(account, message, f['funding_direction'])
        if not account or not slot or f.get(slot) or not raw.startswith(account):
            return None
        tail = raw[len(account):]
        if not re.fullmatch(r'\s*(?:借出|出借|融出|融入|借|出)(?:的|哈|哦|呀|吧|了)?[\s，。!！~～]*', tail):
            return None
        patch = {slot: account}
    proposal = e['apply_events'](message, state, [{
        'event_type': 'update', 'target_id': iid, 'fields': patch,
        'field_sources': {k: [message['message_id']] for k in patch},
    }])
    return proposal if proposal.get('processing_status') == 'ok' else None


def fb_composite_rate(message, state, e, guard, raw):
    """没有独立档位标识的同期限组合价格，保留为一条待核行情。"""
    if ('\n' in raw or message.get('source_text_complete') is False
            or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal'))
            or not re.search(r'\d\s*[+＋\-－]\s*\d+[.]\d+', raw)
            or guard('CG_NONASSERTIVE').search(raw) or guard('CG_NEW_ORDER').search(raw)
            or guard('CG_THIRD_PARTY').search(raw) or FB_ACTION.search(raw)
            or FB_PAYEE.search(raw) or FB_GRADE.search(raw)
            or re.search(r'分档|各档|第.{1,3}档|分别|以上|以下|起量|至少|单笔|押券|验券|成交|改价|加点|bp|赎回', raw, re.I)):
        return None
    tenors = e['_source_tenors'](raw)
    if (len(tenors) != 1 or len(FB_TENOR.findall(raw)) != 1 or e['_amounts'](raw)
            # 通用利率抽取会过滤正负调整项，此处仅统计明确写出的小数，不解释算式。
            or len(re.findall(r'(?<![\d.])\d{1,2}\.\d+(?![\d.])', raw)) < 3
            or any(e['_quote_limits'](raw).values())):
        return None
    direction = e['_direction_from_source'](message, _fb_dir_subject(raw, message, state))
    if not direction:
        return None
    fields = {'tenor': next(iter(tenors)), 'funding_direction': direction}
    proof = {k: {'kind': 'explicit', 'message_ids': [message['message_id']]} for k in fields}
    out = fb_fact(message, state, e, 'COMPOSITE_RATE_REVIEW',
                  [{'intent': '行情', 'fields': fields, 'field_sources': proof}],
                  '组合报价未明确分档，仅保留一条待核行情，不自动承价')
    source = (out['state'].get('sources') or {}).get(message['message_id'])
    if source:
        source['rate_requires_review'] = True
    return out


def fb_summed_inquiry(message, state, e, guard, raw):
    """加总金额表达式（如“出隔夜 5.24+1.25+10亿”、“1.48出隔夜 1.878++0.861+1.538”）合并为一笔询价。"""
    if ('\n' in raw or not any(ch in raw for ch in ('+', '＋'))
            or guard('CG_NONASSERTIVE').search(raw) or guard('CG_DEAL_NEGATION').search(raw)
            or guard('CG_THIRD_PARTY').search(raw)
            or re.search(r'撤|改|取消|换券|不借|不出|另起|另开|分别|或者|报价表|库存|全场|广播|成交|done|单笔|以上|以下|起量|bp', raw, re.I)):
        return None
    sums = e['_amount_sums'](raw) if '_amount_sums' in e else []
    if len(sums) != 1:
        return None
    _, _, total_wan, parts_wan = sums[0]
    tenors = e['_source_tenors'](raw)
    amounts = e['_amounts'](raw)
    rates = e['_rates'](raw)
    if len(tenors) != 1 or len(amounts) != 1 or abs(amounts[0] - total_wan) > 1e-8 or len(rates) > 1:
        return None
    if not e['_exact_money_terms'](raw, amounts, rates):
        return None
    subject = _fb_dir_subject(raw, message, state)
    direction = e['_direction_from_source'](message, subject)
    if not direction:
        return None
    tenor = next(iter(tenors))
    fields = {'funding_direction': direction, 'tenor': tenor, 'amount_wan': total_wan}
    if rates:
        fields['rate_pct'] = rates[0]
    account_text = FB_ACCOUNT_TIME_PREFIX.sub('', raw)
    work = account_text
    account = fb_account(account_text, state, guard)
    acct_from_transfer = False
    if not account:
        m_lead = re.match(
            r'^\s*([\w（）()—－-]{2,48}?)[\s，,：:]+(?=(?:\d+(?:\.\d+)?\s*[%％]?\s*)?(?:正回购|逆回购|借出|出借|借|出|融入|融出|收))',
            work,
        )
        if (m_lead and guard('cg_account_shape_ok')(m_lead[1], state)
                and not e['_collateral_label'](m_lead[1]) and not guard('cg_asset_class_only')(m_lead[1])
                and not FB_TENOR.search(m_lead[1]) and not FB_AMOUNT.search(m_lead[1])):
            account = m_lead[1]
            work = work[:m_lead.start(1)] + ' ' + work[m_lead.end(1):]
    else:
        work = work.replace(account, ' ', 1)
    if not account:
        m_tail = re.search(
            r'(?:^|[\s，,；;])(?:(发(?:给|到)?)\s*)?([\w（）()—－-]{2,48}?(?:号|期|户|计划|产品|专户|组合|理财|资管|信托|银行|证券|基金|宝))\s*[。！!~～]*$',
            work,
        )
        if (m_tail and guard('cg_account_shape_ok')(m_tail[2], state)
                and not e['_collateral_label'](m_tail[2]) and not guard('cg_asset_class_only')(m_tail[2])
                and not FB_TENOR.search(m_tail[2]) and not FB_AMOUNT.search(m_tail[2])):
            account = m_tail[2]
            acct_from_transfer = bool(m_tail[1])
            work = work[:m_tail.start()] + ' '
    if account:
        profile = extract_identity_profile(message, state)
        if acct_from_transfer:
            slot = guard('cg_lender_slot')(direction)
        else:
            own = message['message_direction'] == 'sent' or subject == 'local'
            slot = 'our_account_raw' if own else 'counterparty_account_raw'
        if not slot or (slot == 'our_account_raw' and _fb_is_blocked_our_account(account, profile)):
            return None
        fields[slot] = account
    work = e['SETTLEMENT_TERM'].sub(' ', work)
    work = e['_AMOUNT_SUM_RE'].sub(' ', work)
    work = FB_TENOR.sub(' ', work)
    # 剥离常见押品/评级/市场修饰（如“押利率债”“押AAA信用债”“可押存单”），保留单笔询价。
    work = re.sub(
        r'(?:只|仅|可|限|全|不)?(?:质押品|抵押品|押品|质押券|押券|压券|质押|押|压)?'
        r'(?:类型|要求|类别)?(?:\s*[:：])?(?:\s*(?:只限|仅限|限制为|限定为|要求|只收|仅收|限|为|用))?'
        r'\s*(?:(?:AAA|AA[+＋\-]?|A[+＋\-]?|国债|国开债?|政金债|政策性金融债|金融债|利率债?|'
        r'同业存单|国股存单|存单|CD|信用债?|地方政府债|地方债|商金债?|城投债?|企业债|公司债|'
        r'二级资本债|二永债?|次永|永续债?|PPN|铁道债?|上清|中债|银行间|国企|央企|非银|宽松|早还|整量|散量|取整)[\s、/，,]*)+',
        ' ',
        work,
        flags=re.I,
    )
    work = re.sub(r'正回购|逆回购|借入|借出|出借|融入|融出|借|出|收|资金|金额|年化?利率|年化|利率|价格|期限|报价|本金|总量|询价|回购|利息|报量|总额', ' ', work)
    if re.sub(r'[\s\d.,，。%％：:！!（）()、~～+＋]+', '', work):
        return None
    event = {
        'event_type': 'open',
        'fields': fields,
        'amount_parts_wan': parts_wan,
        'field_sources': {k: [message['message_id']] for k in fields},
    }
    if subject != 'sender':
        event['direction_subject'] = subject
    return e['apply_events'](message, state, [event])


def _fb_offer_scope(message, state):
    links = globals().get('_reference_ids')
    if links is None:
        from huaxia.repo_parser.targets import _reference_ids as links
    ids, error = links(message, state)
    if error:
        return [], error
    if ids is not None and not ids:
        return [], 'REFERENCE_NOT_FOUND'
    named = message.get('target_quote_id')
    if named:
        if not isinstance(named, str) or named not in (state.get('business_quotes') or {}):
            return [], 'TARGET_NOT_FOUND'
        if ids is not None and named not in ids:
            return [], 'REFERENCE_TARGET_CONFLICT'
        ids = [named]
    return ids, ''


def _fb_new_tenor_or_reply(message, state, e, guard, raw):
    """引用提供对话关系。新期限的独立报价不继承被引行情的业务编号、量价或产品。"""
    if (message.get('target_ordinal')
            or message.get('conversation_type') == 'group'
            or message.get('source_text_complete') is False or '\n' in raw or len(raw) > 180):
        return None
    initial = not (state.get('quotes') or state.get('inquiries') or message.get('historical_reference_id'))
    if initial and not re.search(r'^(?:另(?:出|借|融入|融出)|再报)|[+＋]|[，,]\d{3}(?:[.．]\d+)?', raw):
        return None
    text = e['_norm'](raw).strip().rstrip('。!！?？~～ ')
    text = re.sub(r'(?:来不来|要不要|接不接|拿不拿|可以吗|行不行|行吗|可以不|可否|怎么样|如何)$', '', text).rstrip()
    periods = list(FB_TENOR.finditer(text))
    if len(periods) > 1 or (not periods and '+' not in text):
        return None
    # 只接管纯报价；改量、问句、成交、押券清单和多笔指令仍须走各自的目标核验。
    if guard('CG_NEW_ORDER').search(text) or re.search(r'^(?:另开|另起|新开|新增)(?:一笔)?', text):
        # 保留新单动词和主体，交给 am_special 判定是新行情还是新询价。
        return None
    body = re.sub(r'^(?:再报(?:一笔)?|另(?=出|借|融入|融出))\s*', '', text)
    new_offer = body != text or bool(message.get('historical_reference_id'))
    rest = FB_TENOR.sub(' ', body)
    rest = re.sub(r'借出|出借|融出|融入|报价|利率|借|出', ' ', rest)
    if re.search(r'[^\d.,%+eEwWkK亿元万千个\s]', rest):
        return None
    rates, amounts = e['_rates'](text), e['_amounts'](text)
    if (len(rates) > 1 or len(amounts) > 1 or not e['_exact_money_terms'](text, amounts, rates)
            or not (rates or amounts or FB_TENOR.fullmatch(body))):
        return None
    tenor = e['_tenor'](periods[0][0]) if periods else None
    if not tenor and not (rates and amounts and e['_amount_sums'](text)):
        return None
    direction = e['_direction_from_source'](message, 'sender')
    if initial:
        # 独立的分户金额与利率可先记录报价，缺少期限或方向不能补造，也不能触发成交。
        # 同时具备方向、期限的分户报价交给 fb_summed_inquiry 建立一笔询价。
        grouped = e['_amount_sums'](text)
        if (not amounts or not rates or (grouped and direction and tenor)
                or (not grouped and not (direction and tenor))
                or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot', 'target_quote_id'))):
            return None
        fields = {'amount_wan': amounts[0], 'rate_pct': rates[0]}
        if tenor:
            fields['tenor'] = tenor
        if direction:
            fields['funding_direction'] = direction
        result = e['apply_events'](message, state, [{'event_type': 'quote', 'fields': fields}])
        if result.get('processing_status') == 'ok' and result.get('quote_results'):
            result['independent_market'] = True
            return result
        return None
    ids, error = _fb_offer_scope(message, state)
    if error:
        return fb_fact(message, state, e, error, warning='报价引用无法核实，未变更原单')
    active = [q for q in [*state.get('quotes', []), *state.get('inquiries', [])]
              if q.get('status') not in ('cancelled', 'withdrawn') and not q.get('superseded_by_quote_id')
              and (ids is None or q.get('business_quote_id') in ids or q.get('quote_id') in ids)]
    terms = {q['fields']['tenor'] for q in active if q['fields'].get('tenor')}
    if tenor and (new_offer or (terms and tenor not in terms)):
        if state.get('business_date') != e['_date'](message):
            return fb_fact(message, state, e, 'CROSS_DAY_NEW_QUOTE', warning='跨日引用不能在旧交易日新增报价')
        fields = {'tenor': tenor}
        if rates:
            fields['rate_pct'] = rates[0]
        if amounts:
            fields['amount_wan'] = amounts[0]
        if direction:
            fields['funding_direction'] = direction
        result = e['apply_events'](message, state, [{'event_type': 'quote', 'fields': fields}])
        if result.get('processing_status') == 'ok' and result.get('quote_results'):
            result['independent_market'] = True
            for q in result['quote_results'] + result['state']['quotes']:
                if q.get('source_message_id') == message['message_id']:
                    q.update(independent_offer=True, publication=True)
        return result
    if new_offer or not rates or not amounts or not e['_amount_sums'](text):
        return None
    # 已有明确在谈对象的对手复合报量。禁止改写已成交、待审或另一方向的单。
    candidates = [q for q in active if q.get('inquiry_id') and q.get('status') == 'draft'
                  and (not tenor or q['fields'].get('tenor') == tenor)
                  and (not direction or q['fields'].get('funding_direction') == direction)]
    if len(candidates) != 1:
        return None
    target = candidates[0]
    origin = state.get('sources', {}).get(target.get('created_message_id')) or {}
    if (not origin or origin.get('message_direction') == message['message_direction']
            or not guard('cg_bound_participant')(target, message)
            or target['inquiry_id'] in state.get('blocked_inquiries', {})
            or any(d.get('inquiry_id') == target['inquiry_id'] for d in state.get('deals', []))):
        return None
    event = {'event_type': 'update', 'target_id': target['inquiry_id'],
             'fields': {'amount_wan': amounts[0], 'rate_pct': rates[0]},
             'field_sources': {k: [message['message_id']] for k in ('amount_wan', 'rate_pct')}}
    result = e['apply_events'](message, state, [event])
    result['targets_reconciled'] = True
    return result


_FB_INVENTORY_DAY = re.compile(
    r'[(（]\s*(?:(?:今|明)[天日]|下?周[一二三四五六日天]|跨[月季年节]|'
    r'(?:[12]?\d|3[01])[日号]|到期)(?:到期)?\s*[)）]')


def _fb_inventory(message, state, e, raw):
    """逐行只报方向、期限和余量。行情之间不串价，也不把总额拆成产品询价。"""
    lines = [s.strip() for s in re.split(r'[\n;；]', raw) if s.strip()]
    if not 2 <= len(lines) <= 40:
        return None
    events, tenors, directions = [], set(), set()
    for line in lines:
        if len(line) > 120:
            return None
        # 仅接受括号内的日历备注。价格、押品、早还、账户等限定需走原有规则。
        body = _FB_INVENTORY_DAY.sub(' ', line)
        terms = e['_source_tenors'](body)
        amounts = e['_amounts'](body)
        if len(terms) != 1 or len(amounts) != 1 or e['_rates'](body):
            return None
        if not e['_exact_money_terms'](body, amounts, ()):
            return None
        direction = e['_direction_from_source'](dict(message, raw_text=body), 'sender')
        rest, count = re.subn(r'借出|出借|融出|融入|借|出', '', body)
        if not direction or count != 1:
            return None
        amount, n = FB_TENOR.subn(' ', rest)
        if n != 1 or not re.fullmatch(r'[\d.,，\s＋+kwe千万亿元]+', amount, re.I):
            return None
        term, = terms
        tenors.add(term)
        directions.add(direction)
        events.append({'event_type': 'quote', 'fields': {
            'funding_direction': direction, 'tenor': term, 'amount_wan': amounts[0]}})
    if len(tenors) != len(lines) or len(directions) != 1:
        return None
    result = e['apply_events'](message, state, events)
    if result.get('processing_status') == 'ok' and len(result.get('quote_results', [])) == len(lines):
        result['independent_market'] = True
        return result
    return None


def _fb_lender_name(message, state, e, guard, raw):
    """对方单独发来出资产品。只补齐已在谈、已报本方户而缺出资户的唯一询价。"""
    if (message['message_direction'] != 'received' or message.get('conversation_type') == 'group'
            or not re.fullmatch(r'[\w（）()—－-]{3,48}', raw)
            or not guard('cg_account_shape_ok')(raw, state)
            or guard('CG_ANY_INSTRUCTION').search(raw) or guard('CG_ACCOUNT_QUESTION').search(raw)
            or guard('CG_NONASSERTIVE').search(raw) or guard('CG_DEAL_NEGATION').search(raw)
            or re.search(r'给|发|等我|等下|等待|稍等|收到|看看|谢谢|辛苦|老板|老师|宝宝|打款|开户|收款|还款|成交'
                         r'|暂时|暂缓|先用|待定|取消|撤|拒绝|不用|稍后|不要|并非|不是|还没|不行', raw)
            or not re.search(r'[a-zA-Z\u4e00-\u9fff]{2}', raw)
            or has_explicit_own_institution_evidence(raw, extract_identity_profile(message, state))
            or not re.search(r'(?:宝|年金|组合|专户|资产管理计划|信托计划|定向计划|[一二三四五六七八九十\d]+号)$', raw)):
        return None
    candidates = []
    for item in state['inquiries']:
        fields = item['fields']
        if (item.get('status') == 'draft' and not fields.get('counterparty_account_raw')
                and all(fields.get(k) not in ('', None) for k in ('our_account_raw', 'tenor', 'amount_wan', 'rate_pct'))
                and guard('cg_account_slot')(raw, message, fields.get('funding_direction')) == 'counterparty_account_raw'):
            candidates.append(item)
    if len(candidates) != 1:
        return None
    item = candidates[0]
    iid = item['inquiry_id']
    if (item.get('issues') or item.get('review_status') == 'needs_clarification'
            or state.get('focus_id') != iid or iid in state.get('blocked_inquiries', {})
            or not guard('cg_bound_participant')(item, message)
            or any(d.get('inquiry_id') == iid for d in state.get('deals') or [])
            or any(raw == i['fields'].get(k) for i in state['inquiries']
                   for k in ('our_account_raw', 'counterparty_account_raw'))):
        return None
    result = e['apply_events'](message, state, [{'event_type': 'update', 'target_id': iid,
        'fields': {'counterparty_account_raw': raw},
        'field_sources': {'counterparty_account_raw': [message['message_id']]}}])
    return result if result.get('processing_status') == 'ok' else None


def _fb_detached_followup(message, state, e, guard, raw):
    """最新话题是独立行情时，不能把未点名的要素投给另一张旧询价。"""
    if (not state.get('inquiries') or not state.get('quotes')
            or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot',
                                            'target_quote_id', 'target_ordinal'))
            or guard('CG_ORDINAL').search(raw) or e['_source_tenors'](raw)
            or re.search(r'这[一二两三四五六七八九十\d]*笔|询价|成交单|[报行][价情]|全[部都]?|都|均|一起|all\b', raw, re.I)):
        return False
    group = state.get('active_offer_ids', [state.get('active_business_quote_id')])
    instruction = re.search(r'改|更正|调量|调价|合计|总计|总共|共计|一共|成交|done\b', raw, re.I)
    if group and not any(q.get('quote_id') in group and (q.get('independent_offer') or 'active_offer_ids' in state and instruction)
               and any(q.get('fields', {}).get(k) is not None for k in ('tenor', 'funding_direction', 'amount_wan', 'rate_pct'))
               and q.get('status') not in ('withdrawn', 'cancelled') and not q.get('superseded_by_quote_id')
               for q in state['quotes']):
        return False
    if any(i['fields'].get(k) and i['fields'][k] in raw for i in state['inquiries']
           for k in ('our_account_raw', 'counterparty_account_raw')):
        return False
    return bool(guard('cg_account_shape_ok')(raw, state) or instruction)


def fb_structured_turn(message, state, e, guard):
    """仅处理能够独立确定的清单、分配、条件及价目表。普通对话仍由原有目标规则处理。"""
    raw = guard('cg_strip_broker')(message['raw_text']).strip()
    if '\n' in raw and state.get('inquiries') and FB_PAYEE.search(raw):
        active = [i for i in state['inquiries'] if i['status'] != 'cancelled']
        _, split = fb_split_plan(message, state, e, active)
        if split is not None:
            if not split:
                return fb_fact(message, state, e, 'SPLIT_PAYMENT_CONFLICT', warning='拆分的笔数、账户、期限或金额不一致，请核对')
            return e['apply_events'](message, state, split)
    if re.search(r'[\n；;]', raw) and message.get('source_text_complete') is not False:
        events = e['_structured_quote_events'](message, state, independent_only=True)
        if events:
            _, issue = _fb_offer_scope(message, state)
            if issue:
                return fb_fact(message, state, e, issue, warning='报价引用无法核实，未变更原单')
            if state.get('business_date') != e['_date'](message):
                return fb_fact(message, state, e, 'CROSS_DAY_NEW_QUOTE', warning='跨日引用不能在旧交易日新增报价')
            market = e['apply_events'](message, state, events)
            if market.get('processing_status') == 'ok':
                market['independent_market'] = True
            return market
        if not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot',
                                            'target_quote_id', 'target_ordinal')):
            inventory = _fb_inventory(message, state, e, raw)
            if inventory:
                return inventory
    if any(symbol in raw for symbol in ('+', '＋', '-', '－')):
        observation = fb_composite_rate(message, state, e, guard, raw)
        if observation is not None:
            return observation
    quote = _fb_new_tenor_or_reply(message, state, e, guard, raw)
    if quote is not None:
        return quote
    if state.get('inquiries') and guard('cg_non_account_reply')(raw):
        return fb_fact(message, state, e, 'NON_ACCOUNT_REPLY', ordinary_reply=True)
    if _fb_detached_followup(message, state, e, guard, raw):
        return fb_fact(message, state, e, 'TARGET_AMBIGUOUS', warning='新行情和旧询价同时存在，请指明操作对象')
    if raw and state.get('inquiries'):
        extra = fb_draft_supplement(message, state, e, guard, raw)
        if extra is not None:
            return extra
    if (not raw or message.get('source_text_complete') is False or FB_ACTION.search(raw)
            or re.search(r'如果|假如|要是|暂不|撤回|[不未没](?:要|能|可)?发|改量|改价|调量|调价|改户', raw)
            or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal'))):
        return None
    if state.get('inquiries') and not message.get('reply_snapshot'):
        if re.fullmatch(r'(?:先|就)?给(?:了)?[。!！\s]*', raw):
            # 没有受事的单独动词不提供新产品、交易员或成交证据。
            return fb_fact(message, state, e, 'UNSPECIFIED_RECIPIENT', ordinary_reply=True)
        lender = _fb_lender_name(message, state, e, guard, raw)
        if lender is not None:
            return lender
    selected = fb_counter_request(message, state, e, guard, raw)
    if selected is None:
        selected = fb_offer_selection(message, state, e, guard, raw)
    if selected is not None:
        return selected
    prices = fb_quote_reply(message, state, e, guard, raw)
    if prices is None:
        prices = fb_market_terms(message, state, e, guard, raw)
    if prices is not None:
        return prices
    lines = [x.strip() for x in re.split(r'[\n；;]+', raw) if x.strip()]
    if len(lines) > 1:
        board = fb_board(message, state, e, lines)
        if board:
            return board
        if len(lines) >= 3 and sum(bool(FB_PAYEE.search(x)) for x in lines[1:]) >= 2:
            collateral = next((i for i, s in enumerate(lines[1:], 1)
                               if re.search(r'[验对兑]券|\d{6,12}\.[a-zA-Z]{2,4}(?![a-zA-Z])', s)), None)
            allocation = fb_allocation(message, state, e, guard, lines[:collateral])
            if allocation:
                if collateral is not None:
                    # 混合清单不能用券码、面额或折扣补齐分户，独立展示待核身份。
                    return fb_fact(message, state, e, 'ALLOCATION_MIXED', warning='分户与券单同发，请核对各自归属',
                                   collateral_text='\n'.join(lines[collateral:]))
                return allocation
        if not (guard('CG_NONASSERTIVE').search(raw) or guard('CG_NEW_ORDER').search(raw)):
            market = fb_offers_with_conditions(message, state, e, lines, guard)
            if market:
                return market
        if len(lines) <= 40:
            return fb_list(message, state, e, guard, lines)
        return None
    negotiation = fb_pending_rate_turn(message, state, e, guard, raw)
    if negotiation is not None:
        return negotiation
    publication = fb_independent_quote(message, state, e, guard, raw)
    if publication is not None:
        return publication
    direct = fb_direct_inquiry(message, state, e, guard, raw)
    if direct is not None:
        return direct
    summed = fb_summed_inquiry(message, state, e, guard, raw)
    if summed is not None:
        return summed
    amounts = e['_amounts'](raw)
    if len(amounts) == 2:
        resolved = fb_resolve_amount(message, state, e, guard, raw, amounts)
        if resolved is not None:
            return resolved
        return fb_distinct_amounts(message, state, e, guard, raw)
    if len(amounts) != 1 or e['_rates'](raw) or e['_source_tenors'](raw):
        return None
    # 只有数量的承接跨过了否定或流程性回复时，不能把更早的唯一反向报价当作目标。
    pending = state.get('pending_question') or {}
    asks_amount = pending.get('question_field') == 'amount_wan'
    if ((state.get('quotes') or asks_amount) and not e['_direction_from_source'](message, _fb_dir_subject(raw, message, state))
            and re.search(r'(?:来|拿|收|接)\s*[\d.]', raw)):
        last_id = state.get('last_message_id')
        latest = (state.get('sources') or {}).get(last_id) or {}
        interrupted = FB_OFFER_INTERRUPTED.search(latest.get('raw_text', ''))
        # 旧追问可能仍在快照中。只有对侧正在追问一笔有效询价，才能越过同句中的限制语。
        target = next((i for i in state.get('inquiries', []) if i['inquiry_id'] == pending.get('target_id')), None)
        blocked = pending.get('target_id') in (state.get('blocked_inquiries') or {})
        live = (asks_amount and target and target.get('status') not in ('cancelled', 'needs_clarification')
                and not blocked and pending.get('message_id') == last_id
                and pending.get('asked_by') == latest.get('message_direction') != message['message_direction']
                and latest.get('source_text_complete') is not False and guard('cg_bound_participant')(target, message))
        if not live and (interrupted or (asks_amount and blocked)):
            result = fb_fact(message, state, e, 'UNBOUND_AMOUNT',
                             [{'intent': '询价', 'fields': {'amount_wan': amounts[0]}}],
                             '未明确承接哪笔询价，请核对方向与期限')
            if asks_amount and result['state'].get('last_message_id') == message['message_id']:
                result['state']['pending_question'] = None
            return result
    if (FB_GRADE.search(raw) and re.search(r'限|以内|以上|以下|单笔|每[户家]|起|不超', raw)
            and not re.search(r'借|出|融入|融出|拿|收|要|给|成交|确认|兑券|验券|对券', raw)):
        return fb_fact(message, state, e, 'COLLATERAL_CONDITION',
                       no_amount_reason='collateral_condition', no_amount_field_empty=True)
    # 账户短称与报价数字相邻时，尾号属于账户。只显示本轮所问的要素，不替用户选择在谈单。
    match = re.match(r'^([\w（）()－-]{2,40}\d+号?)\s+(?=\d)', raw)
    if (match and re.search(r'[?？]|吗|可否|行不', raw) and guard('cg_account_shape_ok')(match[1], state)):
        sent = message['message_direction'] == 'sent'
        slot = 'our_account_raw' if sent else 'counterparty_account_raw'
        names = {i['fields'].get(slot) for i in state.get('inquiries', [])
                 if i.get('status') != 'cancelled' and (sent or i.get('counterparty_sender_id') == message['sender_id'])}
        if any(name and match[1] in name for name in names):
            row = {'intent': '询价', 'fields': {slot: match[1], 'amount_wan': amounts[0]}}
            return fb_fact(message, state, e, 'ACCOUNT_AMOUNT_QUESTION', [row], '账户已提及，具体业务待核')
    return None


def fb_offer_events(message, state, e):
    """明确的独立供给句和逐行带评级行情，不能把评级限制内的数当成库存。"""
    raw = message['raw_text']
    if (message['message_direction'] != 'received' or message.get('reply_to_message_id') or message.get('reply_reference')
            or FB_ACTION.search(raw) or re.search(r'[?？]|吗|能否|如果|不出|暂不|成交|给你|给我', raw)):
        return None
    lines = [line.strip() for line in raw.splitlines() if line.strip()]
    graded = any(FB_GRADE.search(line) for line in lines)
    if not graded and not re.search(r'出(?:一点|点|一些|些|部分|少量|大额|小额|短|长|几|大|小)', raw):
        return None
    events = []
    for index, line in enumerate(lines):
        if index == 0 and len(lines) > 1 and not FB_TENOR.search(line) and not re.search(r'\d', line):
            continue
        grade = FB_GRADE.search(line)
        core = line[:grade.start()] if grade else line
        strip_fn = globals().get('cg_strip_broker')
        if strip_fn is None:
            from huaxia.context_guards import cg_strip_broker as strip_fn
        core_clean = strip_fn(core)
        periods, rates, amounts = e['_source_tenors'](core_clean), e['_rates'](core_clean), e['_amounts'](core_clean)
        subj = _fb_dir_subject(core_clean, message, state)
        direction = e['_direction_from_source']({**message, 'raw_text': core_clean}, subj)
        if not direction or len(periods) != 1 or len(rates) != 1 or len(amounts) > 1:
            return None
        fields = {'funding_direction': direction, 'tenor': next(iter(periods)), 'rate_pct': rates[0]}
        if amounts and not e['_quote_limits'](core_clean)['min_ticket_wan']:
            fields['amount_wan'] = amounts[0]
        ev = {'event_type': 'quote', 'fields': fields}
        if subj != 'sender':
            ev['direction_subject'] = subj
        events.append(ev)
    return events if 0 < len(events) <= 40 else None


def fb_annotate_quotes(result, message, state, e):
    """保留来源行的评级限制，并区分主动发布与对一笔具体询价的回复。"""
    quotes = result.get('quote_results') or []
    if (not quotes or (result.get('processing_status') not in ('ok', 'success') and not result.get('independent_market'))
            or result.get('privacy_filtered') or message.get('source_text_complete') is False):
        return
    raw = message['raw_text']
    direct = (message.get('reply_to_message_id') or message.get('reply_reference') or message.get('target_quote_id')
              or re.search(r'给你|给我|这笔|那笔|你[的们]|[?？]|改为|改成|更正', raw))
    independent = not direct and any(re.match(r'^\s*(?:早[~～，,\s]*)?(?:借出|出借|借|出|融入|融出)', ln) for ln in raw.splitlines())
    if not direct and re.search(r'出(?:一点|点|一些|些|部分|少量|大额|小额|短|长|大|小|几)', raw):
        independent = True
    # 未标明发布性质的多笔实量、实价组合，继续按可承接的多档询价展示。
    if (len(quotes) > 1 and not result.get('independent_market') and all(q['fields'].get('amount_wan') is not None for q in quotes)
            and not FB_PUBLICATION.search(raw)):
        independent = False
    lines = [ln.strip() for ln in raw.splitlines() if FB_TENOR.search(ln) and e['_rates'](ln)]
    saved = {q['quote_id']: q for q in result['state'].get('quotes', [])}
    for index, quote in enumerate(quotes):
        fields = quote['fields']
        if result.get('independent_market') and len(quotes) == 1:
            quote['publication'] = True
            saved[quote['quote_id']]['publication'] = True
        if (independent and fields.get('funding_direction') and (fields.get('tenor') or fields.get('tenor_options'))
                and fields.get('rate_pct') is not None):
            quote['publication'] = True
        if len(lines) != len(quotes):
            continue
        line = lines[index]
        grade = FB_GRADE.search(line)
        if not grade or fields.get('tenor') not in e['_source_tenors'](line) or fields.get('rate_pct') not in e['_rates'](line[:grade.start()]):
            continue
        restriction = line[grade.start():].strip()
        if len(restriction) > 120 or re.search(r'[?？]|成交|更正|改量', restriction):
            continue
        for q in (quote, saved.get(quote['quote_id'])):
            if q is None:
                continue
            prior = q['fields'].get('rating_requirement_raw')
            if prior:
                if not restriction.casefold().startswith(prior.casefold()) or not FB_AMOUNT.search(restriction):
                    continue
                if q.get('independent_offer'):
                    # 展示保留本档完整评级与起量说明，匹配只用单独的评级和金额条件。
                    if not q['fields'].get('collateral_types') and q['fields'].get('ticket_condition'):
                        q['fields']['collateral_summary'] = restriction
                    continue
            q['fields']['rating_requirement_raw'] = restriction
            q.setdefault('field_sources', {})['rating_requirement_raw'] = {
                'kind': 'explicit', 'message_ids': [message['message_id']],
                'evidence_complete': message.get('source_text_complete', True)}
