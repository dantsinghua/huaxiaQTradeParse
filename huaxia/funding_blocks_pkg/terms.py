"""资金块基础常量、方向主体判定、账户/条款校验与配对条款解析。"""

import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.identity import (
        classify_institution_tier, extract_identity_profile, has_explicit_own_institution_evidence,
        is_external_lookalike,
    )
    from huaxia.amount_expression import AMOUNT_NUMBER_PATTERN, MONEY_UNIT_PATTERN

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


# 单行领价后，每个期限须独立复述同一方向。量型标签不提供可承接的本金。
_FB_SHARED_RATE = re.compile(
    r'\d{1,2}(?:\.\d+)?[ \t]*[%％][ \t]*(?P<side>出借|借出|融出|融入|出|借)[ \t]*(?:'
    + FB_TENOR.pattern + r')(?:(?:[ \t]*[、,，][ \t]*|[ \t]+)(?P=side)[ \t]*(?:'
    + FB_TENOR.pattern + r'))+[ \t]*(?:整量|散量)?[ \t。!！~～]*', re.I)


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
