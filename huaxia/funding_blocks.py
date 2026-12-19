"""资金清单的本轮事实。仅从原文取值，不把转述、分配或重列当成交。"""
import math
import re
from decimal import Decimal

if 'has_explicit_own_institution_evidence' not in globals():
    from huaxia.identity import extract_identity_profile, has_explicit_own_institution_evidence


_FB_DIR_VERB_RE = re.compile(
    r'(?<!不)(?<!没)(?<!未)(?:借出|出借|融入|融出|正回购|逆回购|借(?!出|期)|'
    r'(?<!发)(?<!借)出(?=$|\s|给|隔夜|O/N|ON(?![A-Za-z])|资金|宽松|整量|存单|信用|利率|上清|中债|在账|在库|国股|地方|二级|社保|货币|早还|CD|\d))|'
    r'(?<![固增应净丰创])(?<!不)(?<!没)(?<!未)收(?=$|\s|资金|隔夜|O/N|ON(?![A-Za-z])|国股|信用|大?整量|\d(?!\d*号))',
    re.I,
)


def _fb_dir_subject(seg, message, state=None):
    if message.get('message_direction') != 'received':
        return 'sender'
    m = _FB_DIR_VERB_RE.search(seg or '')
    if not m:
        return 'sender'
    lead = (seg or '')[:m.start()].strip()
    if not lead:
        return 'sender'
    profile = extract_identity_profile(message, state)
    return 'local' if has_explicit_own_institution_evidence(lead, profile) else 'sender'


FB_TENOR = re.compile(r'隔夜|O/N|(?<![A-Z])ON(?![A-Z])|[1-9]\d*\s*(?:个月|天|日|月|[DM])', re.I)
FB_GRADE = re.compile(r'(?<![A-Z])(?:AAA|AA[+＋\-]?|A[+＋-])(?=$|[^A-Z])', re.I)
FB_ACCOUNT = re.compile(r'^\s*([\w（）()—－-]{2,48}?)\s*(?=借|出|融入|融出)')
FB_PAYEE = re.compile(r'(?:发给|发到|发(?!行|票|布|单号)|给)\s*(?:账户|户名)?[：:]?\s*([^\s，,。；;：:]{2,60})')
FB_AMOUNT = re.compile(r'(?<![\d.])(\d+(?:\.\d+)?)\s*(?:kw|[kwe]|亿元|万元|亿|万|元)', re.I)
FB_ACTION = re.compile(r'撤销|取消|作废|修改|调整|改成|改为|更正|不借|不出|不再|另起|第[一二三四五六七八九十\d]+笔')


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
    line = re.sub(r'^(?:今天|今日|昨天|昨日|明天|明日|上午|下午)[:：，,\s]*', '', line)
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
    if not amounts or original.get(slot) or target.get('status') != 'draft':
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
        if (subj == 'sender' and not re.match(r'^(?:借|出|融入|融出|正回购|逆回购)', line)) or re.search(r'成交|确认|改|换|补|发给|发单|给我|给你', line):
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


def fb_structured_turn(message, state, e, guard):
    """仅处理能够独立确定的清单、分配、条件及价目表。普通对话仍由原有目标规则处理。"""
    raw = guard('cg_strip_broker')(message['raw_text']).strip()
    if (not raw or message.get('source_text_complete') is False or FB_ACTION.search(raw)
            or re.search(r'如果|假如|要是|暂不|撤回|[不未没](?:要|能|可)?发|改量|改价|调量|调价|改户', raw)
            or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal'))):
        return None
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
    amounts = e['_amounts'](raw)
    if len(amounts) == 2:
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
        interrupted = re.search(r'不行|没法|不出|不借|不收|等等|稍等|先问|没了|不要|不了|不够|没有|不拿|不做|还没|我问', latest.get('raw_text', ''))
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
    independent = not direct and any(re.match(r'^\s*(?:早[~～，,\s]*)?(?:借|出|融入|融出)', ln) for ln in raw.splitlines())
    if not direct and re.search(r'出(?:一点|点|一些|些|部分|少量|大额|小额|短|长|大|小|几)', raw):
        independent = True
    # 未标明发布性质的多笔实量、实价组合，继续按可承接的多档询价展示。
    if (len(quotes) > 1 and not result.get('independent_market') and all(q['fields'].get('amount_wan') is not None for q in quotes)
            and not re.search(r'行情|报价表|库存|供给|各位|全场|广播|今日|可出|散量|整量', raw)):
        independent = False
    lines = [ln.strip() for ln in raw.splitlines() if FB_TENOR.search(ln) and e['_rates'](ln)]
    saved = {q['quote_id']: q for q in result['state'].get('quotes', [])}
    for index, quote in enumerate(quotes):
        fields = quote['fields']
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
            if prior and (not restriction.casefold().startswith(prior.casefold()) or not FB_AMOUNT.search(restriction)):
                continue
            q['fields']['rating_requirement_raw'] = restriction
            q.setdefault('field_sources', {})['rating_requirement_raw'] = {
                'kind': 'explicit', 'message_ids': [message['message_id']],
                'evidence_complete': message.get('source_text_complete', True)}
