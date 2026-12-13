"""Deterministic post-model guards for contextual money events (M1) and
explicit-resolution helpers for the M4 amendment policy.

Stdlib only: this file is inlined into Dify Code nodes. All public names are
prefixed with ``cg_`` so they cannot collide with other inlined modules.
No I/O, network, model or trading access.
"""
import copy as _cg_copy
import re as _cg_re

CG_FIELDS = ('our_account_raw', 'funding_direction', 'huaxia_repo_direction', 'tenor', 'amount_wan', 'rate_pct',
             'counterparty_account_raw', 'counterparty_institution_raw', 'our_trader_raw', 'counterparty_trader_raw')
CG_ACCOUNT_KEYS = ('our_account_raw', 'counterparty_account_raw', 'counterparty_institution_raw')
CG_TRADER_OF = {'our_account_raw': 'our_trader_raw', 'counterparty_account_raw': 'counterparty_trader_raw',
                'counterparty_institution_raw': 'counterparty_trader_raw'}
CG_CORE = ('funding_direction', 'tenor', 'amount_wan', 'rate_pct')
CG_GARBAGE = _cg_re.compile(r'(?:给|好|行|可以|要|有|借|出|在出|还有|ok|OK|okk|嗯+|是滴?|对|收到|稍等)')
CG_THIRD_PARTY = _cg_re.compile(r'另一家|不是(?:你们)?刚才(?:那|这)笔|不是你们(?:那|这)笔|与你们无关')
CG_RESOLUTION = _cg_re.compile(r'以.{0,16}为准|写错|应为|更正为|更正成')
CG_QUESTION = _cg_re.compile(r'(?:[？?]|吗[？?]?)\s*[~～。.!！]*\s*$')
CG_NUMERIC = _cg_re.compile(r'[0-9０-９]|[零一二两三四五六七八九十百千]+\s*(?:亿|千万|百万|万|个点|bp|BP|[kK][wW]|[eEwW](?![a-zA-Z]))')
CG_VOLUME_CHANGE = _cg_re.compile(r'加量|减量|追加|加点量|减点量|再加|再减|多加|少点量')
# G10 account shape (configurable): product / account feature words, and non-account phrases.
CG_ACCOUNT_MARKERS = ('号', '资管', '理财', '基金', '信托', '专户', '计划', '产品', '宝', '户', '账户', '帐户', '银行', '证券',
                      '保险', '年金', '组合', '集合', '单一', '私募', '期货', '公司', '分行', '支行')
CG_ACCOUNT_NOT_NAME = _cg_re.compile(
    r'^(?:信用|利率|存单|CD|同业存单|国债|地方债|政金债|城投|金融债|商金债|二级|永续|信用债|利率债|AAA|AA\+?|隔夜|[0-9]+\s*(?:[天dDmM]|个月)|'
    r'借|出|借入|借出|融入|融出|正回购|逆回购|质押|押|券|债|现金|非现金|非?现金户|非?专户|账户|产品|本方户|对手户|户)(?:债|券)?(?:的|吧|呢|啊|哈)?$', _cg_re.I)
CG_ACCOUNT_QUESTION = _cg_re.compile(r'[?？]|吗|怎么|哪[个里儿]?|什么|啥|多少|如何|是否')
# 单要素应答（利率OK/金额没问题/期限可以/价格OK…）: agreeing on one term is never a deal confirmation or review release.
CG_TERM_WORDS = r'(?:利率|价格|价钱|价|金额|量|数量|期限|天数|账户|户名|户|对手|押品|押券|券|清算|方向)'
CG_SINGLE_TERM_ACK_WORD = r'(?:ok[的a]?|okk+|可以|没问题|行|好[的滴嘞]?|收到|同意|对[的]?|没毛病|接受|也?可以|都?行)'


def cg_no_numeric_question(message):
    """G8: a question that carries no number ("信用隔夜还出？") asks; it neither opens nor changes a record."""
    raw = _cg_text(message)
    return bool(raw) and bool(CG_QUESTION.search(raw)) and not CG_NUMERIC.search(raw)


def cg_no_numeric_volume_change(message):
    """G9: "我加量 稍等" announces a volume change without a value; the record is kept as is."""
    raw = _cg_text(message)
    return bool(CG_VOLUME_CHANGE.search(raw)) and not CG_NUMERIC.search(raw)


def _cg_text(message):
    raw = str(message.get('raw_text') or '').replace('\xa0', ' ')
    return _cg_re.sub(r'\s+', ' ', raw).strip()


def cg_lender_slot(direction):
    """The account named in a funds-transfer instruction ("发XX户") belongs to the lender."""
    return 'counterparty_account_raw' if direction == '借' else 'our_account_raw' if direction == '出' else None


def cg_account_slot(value, message, direction):
    """Return the communication-role slot for an account value, or None when the text gives no role."""
    raw = _cg_text(message)
    value = str(value or '').strip()
    if not value or value not in raw:
        return None
    sent = message.get('message_direction') == 'sent'
    escaped = _cg_re.escape(value)
    if _cg_re.search(escaped + r'\s*(?:借|出|融入|融出)', raw):
        return 'our_account_raw' if sent else 'counterparty_account_raw'
    if _cg_re.search(r'发(?:到|给)?\s*' + escaped, raw) or raw.rstrip('。!！~～') == value:
        return cg_lender_slot(direction)
    return None


def _cg_garbage(value):
    value = str(value or '').strip()
    return len(value) < 2 or bool(CG_GARBAGE.fullmatch(value))


def cg_is_single_term_ack(raw):
    """"利率OK" / "金额没问题" / "期限可以": a term word plus an acknowledgement, nothing else (no number)."""
    text = cg_strip_broker(raw)
    if not text or CG_NUMERIC.search(text):
        return False
    core = _cg_re.sub(CG_DECOR + '+', '', text)
    return bool(_cg_re.fullmatch(r'(?:' + CG_TERM_WORDS + r'(?:也|都|这边|那边)?' + CG_SINGLE_TERM_ACK_WORD + r')+', core, _cg_re.I))


def cg_known_accounts(state):
    """Accounts already established in this conversation (inquiries, deals, master-data matches)."""
    known = set()
    for inq in (state or {}).get('inquiries', []) or []:
        for key in ('our_account_raw', 'counterparty_account_raw', 'counterparty_institution_raw'):
            value = (inq.get('fields') or {}).get(key)
            if isinstance(value, str) and value.strip():
                known.add(value.strip())
    for deal in (state or {}).get('deals', []) or []:
        for key in ('our_account_raw', 'counterparty_account_raw'):
            value = (deal.get('fields') or {}).get(key)
            if isinstance(value, str) and value.strip():
                known.add(value.strip())
    for name in (state or {}).get('known_account_names', []) or []:
        if isinstance(name, str) and name.strip():
            known.add(name.strip())
    return known


def cg_account_shape_ok(value, state):
    """G10: an account value must look like an account: a known account, or a name carrying a product /
    account feature word; never a question, an acknowledgement or a bare direction / tenor / asset word."""
    value = str(value or '').strip()
    if not value:
        return False
    bare = _cg_re.sub(r'[\s~～。，,.!！]+', '', value)
    if CG_ACCOUNT_QUESTION.search(value) or cg_is_ack(bare) or cg_is_decoration(bare) or CG_ACCOUNT_NOT_NAME.fullmatch(bare):
        return False
    if value in cg_known_accounts(state):
        return True
    if _cg_re.search(r'[\u4e00-\u9fa5A-Za-z]{2,}\s*[0-9一二三四五六七八九十]+$', value):
        return True  # product series name such as "金穗9" / "汇盈2"
    return any(marker in value for marker in CG_ACCOUNT_MARKERS)


def _cg_move(fields, sources, old, new):
    fields[new] = fields.pop(old)
    if old in sources:
        sources[new] = sources.pop(old)


def cg_guard_events(events, message, state):
    """Return (guarded_events, actions). Never raises; unknown shapes pass through unchanged."""
    if not isinstance(events, list):
        return events, []
    inquiries = {i.get('inquiry_id'): i for i in (state or {}).get('inquiries', []) if isinstance(i, dict)}
    active = [i for i in inquiries.values() if i.get('status') != 'cancelled']
    raw = _cg_text(message)
    sent = message.get('message_direction') == 'sent'
    no_num_question = cg_no_numeric_question(message)
    no_num_volume = cg_no_numeric_volume_change(message)
    single_term_ack = cg_is_single_term_ack(message.get('raw_text') or '')
    actions = []
    out = []
    for event in events:
        if not isinstance(event, dict):
            out.append(event)
            continue
        event = _cg_copy.deepcopy(event)
        kind = event.get('event_type')
        # G8: a number-free question never opens or changes a record (question events pass through)
        if no_num_question and kind in ('open', 'update'):
            actions.append('G8_NO_NUMERIC_QUESTION:' + kind)
            continue
        # G9: a number-free volume-change announcement keeps the record (no ambiguity, no change)
        if no_num_volume and kind in ('open', 'update', 'ambiguous'):
            actions.append('G9_NO_NUMERIC_VOLUME_CHANGE:' + kind)
            continue
        # G11: agreeing on a single term ("利率OK") confirms nothing: no change, no deal, no review release
        if single_term_ack and kind in ('open', 'update', 'ambiguous', 'cancel'):
            actions.append('G11_SINGLE_TERM_ACK:' + kind)
            continue
        fields = event.get('fields')
        if kind not in ('open', 'update') or not isinstance(fields, dict):
            out.append(event)
            continue
        sources = event.get('field_sources') if isinstance(event.get('field_sources'), dict) else {}
        target = inquiries.get(event.get('target_id')) if kind == 'update' else None
        if kind == 'update' and target is None and not event.get('target_id') and len(active) == 1:
            target = active[0]
        target_fields = (target or {}).get('fields') or {}
        direction = fields.get('funding_direction') or target_fields.get('funding_direction')
        # G2: whitelist (unknown keys would reject the whole message as UNKNOWN_INQUIRY_FIELDS)
        for key in list(fields):
            if key not in CG_FIELDS or key == 'huaxia_repo_direction':
                fields.pop(key)
                sources.pop(key, None)
                actions.append('G2_DROP_UNKNOWN_FIELD:' + key)
        for key in list(sources):
            if key not in CG_FIELDS:
                sources.pop(key)
        # G4: an acknowledgement or verb is never an account / trader name
        for key in CG_ACCOUNT_KEYS + ('our_trader_raw', 'counterparty_trader_raw'):
            if key in fields and fields[key] is not None and _cg_garbage(fields[key]):
                fields.pop(key)
                sources.pop(key, None)
                actions.append('G4_DROP_GARBAGE_ACCOUNT:' + key)
        # G10: account values must have an account shape (the field is dropped, not the event)
        for key in ('our_account_raw', 'counterparty_account_raw'):
            if key in fields and fields[key] is not None and not cg_account_shape_ok(fields[key], state):
                fields.pop(key)
                sources.pop(key, None)
                actions.append('G10_DROP_NON_ACCOUNT_SHAPE:' + key)
        # G1: account side follows the communication role, not the model's guess
        for key in list(fields):
            if key not in CG_ACCOUNT_KEYS or not isinstance(fields.get(key), str) or not fields[key].strip():
                continue
            value = fields[key].strip()
            slot = cg_account_slot(value, message, direction)
            if not slot or slot == key or fields.get(slot) not in (None, value):
                continue
            _cg_move(fields, sources, key, slot)
            old_trader, new_trader = CG_TRADER_OF[key], CG_TRADER_OF[slot]
            if old_trader != new_trader and fields.get(old_trader) and fields.get(new_trader) is None:
                _cg_move(fields, sources, old_trader, new_trader)
            actions.append('G1_ACCOUNT_SLOT:%s->%s' % (key, slot))
        # G7: an account already bound to the other side of the same inquiry is not re-bound here
        if target is not None:
            for key in ('our_account_raw', 'counterparty_account_raw'):
                other = 'counterparty_account_raw' if key == 'our_account_raw' else 'our_account_raw'
                value = fields.get(key)
                if isinstance(value, str) and value and value == target_fields.get(other) and value not in raw:
                    fields.pop(key)
                    sources.pop(key, None)
                    actions.append('G7_DROP_CROSS_SIDE_ACCOUNT:' + key)
        # G5: identity-only fragments do not open an inquiry
        if kind == 'open' and fields and not any(fields.get(k) is not None for k in CG_CORE):
            actions.append('G5_DROP_IDENTITY_ONLY_OPEN')
            continue
        # G6: an explicit third-party broadcast is market data, not an inquiry
        if kind == 'open' and not sent and CG_THIRD_PARTY.search(raw):
            event['event_type'] = 'quote'
            for key in ('our_account_raw', 'counterparty_account_raw', 'our_trader_raw', 'counterparty_trader_raw'):
                fields.pop(key, None)
                sources.pop(key, None)
            actions.append('G6_THIRD_PARTY_TO_QUOTE')
        # G3: a restatement without any new value and without current-message evidence is dropped
        if (kind == 'update' and target is not None and fields and not event.get('amount_delta_wan')
                and not event.get('clear_fields') and not event.get('resolve_issues')):
            current = message.get('message_id')
            grounded = any(current in (sources.get(k) or []) for k in fields) or current in (event.get('source_message_ids') or [])
            if all(target_fields.get(k) == v for k, v in fields.items()) and not grounded:
                actions.append('G3_DROP_RESTATEMENT')
                continue
        # M4: an explicit "以X为准/写错/更正为" with a new grounded value resolves the prior conflict
        if (kind == 'update' and target is not None and not event.get('resolve_issues') and CG_RESOLUTION.search(raw)
                and any(k in ('amount_wan', 'rate_pct', 'tenor') and target_fields.get(k) != v for k, v in fields.items())):
            event['resolve_issues'] = True
            actions.append('M4_EXPLICIT_RESOLUTION')
        if kind == 'update' and not fields and not event.get('amount_delta_wan') and not event.get('clear_fields') and not event.get('resolve_issues'):
            actions.append('DROP_EMPTY_UPDATE')
            continue
        event['fields'] = fields
        event['field_sources'] = sources
        out.append(event)
    return out, actions


def cg_full_restatement(inquiry, message, engine):
    """True when the current message restates amount, tenor, rate and the instruction account of the inquiry."""
    fields = (inquiry or {}).get('fields') or {}
    raw = str(message.get('raw_text') or '')
    try:
        amounts = engine['_amounts'](raw)
        rates = engine['_rates'](raw)
        tenors = engine['_source_tenors'](raw)
    except Exception:  # noqa: BLE001 - a malformed message simply is not a restatement
        return False
    amount, rate, tenor = fields.get('amount_wan'), fields.get('rate_pct'), fields.get('tenor')
    if amount is None or rate is None or not tenor:
        return False
    if not any(abs(float(x) - float(amount)) < 1e-8 for x in amounts):
        return False
    if not any(abs(float(x) - float(rate)) < 1e-8 for x in rates):
        return False
    if tenor not in tenors:
        return False
    slot = cg_lender_slot(fields.get('funding_direction'))
    names = [fields.get(slot)] if slot else []
    names += [fields.get('our_account_raw')]
    return any(isinstance(n, str) and n and n in raw for n in names)


# ---------------------------------------------------------------------------
# 应答语通用口径（docs/应答语语义口径.md，2026-12-11）与中介名剥离（AGENTS.md）
# An acknowledgement has no meaning of its own; it takes the meaning of the most
# recent content message of either side: a non-negated deal intent -> confirms the
# deal; a deterministic modification with a unique target -> confirms that
# modification; anything else -> no business effect.
# ---------------------------------------------------------------------------
CG_BROKER_NAMES = r'(?:国利|国际|中诚|平安利顺|平安|利顺|信唐|上田八木|上田)'
CG_BROKER_PREFIX = _cg_re.compile(
    r'^\s*(?:[【\[]\s*' + CG_BROKER_NAMES + r'\s*[】\]]|' + CG_BROKER_NAMES + r'\s*\d{0,3}\s*[)）:：]|' + CG_BROKER_NAMES + r'\s+(?=\S))\s*')
CG_FACE = r'\[/face/[^\]]*\]'
CG_DECOR = r'(?:' + CG_FACE + r'|[\s,，.。!！~～、…·:：;；\-—^_]|[哈呀啊哦噢呢啦嘞滴哒吧嗷呐呗嘛])'
CG_ACK_WORD = r'(?:好[的滴嘞哒吧呀滴]?|ok[的a]?|okk+|o+k+|1+|嗯+|行|可以|收到|没问题|是[的滴]|对[的滴]?|欧克)'
CG_ACK = _cg_re.compile(r'(?:' + CG_DECOR + r')*' + CG_ACK_WORD + r'(?:(?:' + CG_DECOR + r')*' + CG_ACK_WORD + r')*(?:' + CG_DECOR + r')*', _cg_re.I)
CG_DECORATION_ONLY = _cg_re.compile(r'(?:' + CG_DECOR + r')*')
CG_DEAL_INTENT = _cg_re.compile(
    r'(?:我|那|就|那就|ok|好)?(?:还)?(?:点|点吧|点了|点你|要|要了|要吧|我要|拿|拿了|我拿|收|收了|给你|给你吧|给你了|给我|给我吧|出给你|tkn|taken|gvn|given|done|成交|成交吧|成交了|走|走吧)(?:吗|不)?', _cg_re.I)
CG_DEAL_NEGATION = _cg_re.compile(r'不|别|没法|拿不了|不行|算了|\bref\b|撤', _cg_re.I)
CG_NUMERIC_TOKEN = _cg_re.compile(r'[0-9０-９]+(?:\.[0-9]+)?\s*(?:%|bp|BP|kw|KW|[eEwWkK]|亿|万)?')


def cg_strip_broker(raw):
    """A broker name / numbered broker prefix is decoration (AGENTS.md)."""
    text = str(raw or '').replace('\xa0', ' ')
    previous = None
    while previous != text:
        previous = text
        text = CG_BROKER_PREFIX.sub('', text, count=1)
    return text.strip()


def cg_is_ack(raw):
    """Only confirmation words plus decoration, no price / amount / bond."""
    text = cg_strip_broker(raw)
    return bool(text) and bool(CG_ACK.fullmatch(text))


def cg_is_decoration(raw):
    text = cg_strip_broker(raw)
    return (not text) or bool(CG_DECORATION_ONLY.fullmatch(text))


def cg_deal_intent(raw):
    """A non-negated deal intent such as \"46给你吧\" / \"点\" / \"要了\" / \"还要吗\"."""
    text = cg_strip_broker(raw)
    if not text or CG_DEAL_NEGATION.search(text):
        return False
    core = CG_NUMERIC_TOKEN.sub('', text)
    core = _cg_re.sub(CG_DECOR + '+', '', core)
    core = core.replace('?', '').replace('？', '')
    return bool(core) and bool(CG_DEAL_INTENT.fullmatch(core))


CG_INVITATION = _cg_re.compile(
    r'(?:(?:你|您)(?:再|先|帮忙)?(?:看看|看下|看一下|瞅瞅|考虑下|考虑一下|斟酌下|琢磨下)|(?:再)?看下|看一下)(?:呢|吧|哈|嘛|呀|啊)?', _cg_re.I)
CG_TARGET_TENOR = r'(?:隔夜|O/N|ON|[0-9]+\s*(?:[dDmM天日]|个月))'
CG_PROPOSAL_HISTORY = 20


def cg_is_invitation(raw):
    """Transparent: asking the other side to consider the previous proposal (not \"我看看\" / \"我问问\")."""
    text = _cg_re.sub(CG_DECOR + '+', '', cg_strip_broker(raw)).replace('?', '').replace('？', '')
    return bool(text) and bool(CG_INVITATION.fullmatch(text))


def cg_target_only(message, out, state):
    """Transparent target designation: a message naming only an account / product / tenor with no price,
    amount or action (money analogue of a bare bond name). Returns the target's latest proposal
    (deal intent / modification) as the context, 'other' when it has none, or None when not target-only."""
    if any(isinstance(c, dict) and c.get('event_type') in ('open', 'update', 'cancel', 'quote') for c in out.get('changes', []) or []):
        return None
    text = _cg_re.sub(CG_DECOR + '+', '', cg_strip_broker(message.get('raw_text') or ''))
    short = _cg_re.sub(r'(?:那笔|这笔|这个|那个|的|户)$', '', text)
    if not text:
        return None
    inquiries = [i for i in (state or {}).get('inquiries', []) if i.get('status') != 'cancelled']
    tenor = None
    if _cg_re.fullmatch(CG_TARGET_TENOR, text, _cg_re.I):
        if text.upper() in ('隔夜', 'O/N', 'ON'):
            tenor = '1D'
        else:
            num = _cg_re.match(r'[0-9]+', text).group(0)
            tenor = num + ('M' if _cg_re.search(r'[mM]|个月', text) else 'D')
    matched = []
    for inq in inquiries:
        fields = inq.get('fields') or {}
        names = [fields.get(k) for k in ('our_account_raw', 'counterparty_account_raw') if isinstance(fields.get(k), str) and fields.get(k)]
        if text in names or (short and short in names) or (tenor and fields.get('tenor') == tenor):
            matched.append(inq.get('inquiry_id'))
    if len(set(matched)) != 1:
        return None
    target = matched[0]
    entry = {'message_id': message.get('message_id'), 'kind': 'other', 'target_inquiry_id': target}
    for proposal in reversed((state or {}).get('ack_proposals') or []):
        if proposal.get('inquiry_id') == target:
            entry = dict(proposal, via_target_message_id=message.get('message_id'))
            break
    return entry


def cg_content_kind(message, out, state):
    """Classify the current message as the \"most recent content\" for a later acknowledgement.

    Returns None for acknowledgements, pure decoration and invitations to consider the previous
    proposal (they never become the context). A message that only names a target returns that
    target's latest proposal (or 'other' when it has none).
    """
    raw = str(message.get('raw_text') or '')
    if cg_is_ack(raw) or cg_is_decoration(raw) or cg_is_invitation(raw) or cg_is_single_term_ack(raw):
        return None
    entry = {'message_id': message.get('message_id'), 'kind': 'other'}
    if _cg_re.match(r'^\s*\[withdraw msg\]', raw, _cg_re.I):
        return entry
    pending = (out.get('message_analysis') or {}).get('pending_proposal')
    if isinstance(pending, dict) and pending.get('inquiry_id'):
        return dict(pending, message_id=message.get('message_id'), kind='proposal')
    target_only = cg_target_only(message, out, state)
    if target_only is not None:
        return target_only
    analysis = out.get('message_analysis') or {}
    proposals = [p for p in (out.get('amendment_results') or []) if isinstance(p, dict) and p.get('quote_id')]
    target_qids = {p['quote_id'] for p in proposals}
    held = any(p.get('processing_status') != 'applied' for p in proposals)
    deal_target = None
    if cg_deal_intent(raw):
        active = [i for i in (state or {}).get('inquiries', []) if i.get('status') != 'cancelled']
        focus = (state or {}).get('focus_id')
        deal_target = focus if any(i.get('inquiry_id') == focus for i in active) else (active[0].get('inquiry_id') if len(active) == 1 else None)
    # "46给你吧" both reprices and accepts: once the price change took effect, the acceptance is what a later ack confirms.
    if deal_target and not held:
        entry.update(kind='deal_intent', inquiry_id=deal_target)
        return entry
    if analysis.get('intent') == 'MODIFY' and analysis.get('target_quote_id') and target_qids <= {analysis['target_quote_id']}:
        entry.update(kind='modification', quote_id=analysis['target_quote_id'])
        return entry
    if not analysis.get('intent') or analysis.get('intent') in ('SUPPLEMENT', 'OTHER'):
        applied = [p for p in proposals if p.get('processing_status') == 'applied']
        if len(target_qids) == 1 and applied:
            entry.update(kind='modification', quote_id=next(iter(target_qids)))
            return entry
    if deal_target:
        entry.update(kind='deal_intent', inquiry_id=deal_target)
    return entry


# ---------------------------------------------------------------------------
# 待应答提议（2026-12-11，按应答语通用规则推导）
# A question carrying explicit terms on an existing inquiry ("1.52行吗" / "4000万可以吗" /
# "隔夜1.6要不要" / "这笔改成7天行不行") is a pending proposal: it changes nothing on its own turn.
# The other side's pure acknowledgement (also through transparent messages) puts it into effect;
# any other content makes it lapse; the proposer's own acknowledgement is not a confirmation.
# ---------------------------------------------------------------------------
CG_PROPOSAL_QUESTION = _cg_re.compile(
    r'(?:[？?]|吗|行不行|要不要|好不好|可不可以|可以不|行不|成不成|ok不|OK不)\s*[~～。.!！]*\s*$', _cg_re.I)
CG_NEW_REQUEST = _cg_re.compile(r'再来|再要|另来|另开|新开|另一笔|另起|再借|再出|还有(?:吗|不)?|有吗|有不|有合适')
CG_RATE_SHORTHAND = _cg_re.compile(r'^\s*(\d{2})\s*(?=[?？吗行要好可成]|$)')


def cg_is_ack_deal(raw):
    """\"好的，成交\" / \"可以，成交\" / \"done\": acknowledgement words plus a deal word, no numbers, no negation."""
    text = cg_strip_broker(raw)
    if not text or CG_NUMERIC.search(text) or CG_DEAL_NEGATION.search(text):
        return False
    core = _cg_re.sub(CG_ACK_WORD, '', text, flags=_cg_re.I)
    core = _cg_re.sub(CG_DECOR + '+', '', core).replace('?', '').replace('？', '')
    return bool(core) and bool(CG_DEAL_INTENT.fullmatch(core))


def cg_question_offer_text(message, state, engine):
    """A question with explicit terms on unestablished fields is the proposer's own offer: return its
    declarative form (question tail removed) so the same rules as without \"可以吗\" apply, else None."""
    raw = str(message.get('raw_text') or '')
    text = cg_strip_broker(raw)
    if not text or not CG_PROPOSAL_QUESTION.search(text) or not CG_NUMERIC.search(text) or CG_NEW_REQUEST.search(text):
        return None
    if not [i for i in (state or {}).get('inquiries', []) if i.get('status') != 'cancelled']:
        return None
    stripped = _cg_re.sub(r'[，,\s]*(?:可以吗|行吗|好吗|可以不|行不行|要不要|好不好|可不可以|行不|成不成|ok不|OK不|ok吗|OK吗|吗)?\s*[？?]*\s*[~～。.!！]*\s*$', '', raw).strip()
    if not stripped or stripped == raw.strip() or not CG_NUMERIC.search(stripped):
        return None
    try:
        if not (engine['_rates'](stripped) or engine['_amounts'](stripped) or engine['_source_tenors'](stripped)):
            return None
    except Exception:  # noqa: BLE001
        return None
    return stripped


CG_THIRD_PARTY_ASK = _cg_re.compile(r'哪家|谁家|上家|下家|哪个机构|哪个对手|哪家的|等哪')
CG_ACTION_VERB = _cg_re.compile(r'借|出|融|要|拿|收|给|来|改|换|加|减|成交|点|做|发|撤|取消|报|押|验|对券|更正|以.{0,8}为准')


def cg_third_party_ask(raw):
    """\"上家是哪家\" / \"你家2.93e等哪家~\": asking about a third party, no action, no price -> no model call, no change."""
    text = cg_strip_broker(raw)
    if not text or not CG_THIRD_PARTY_ASK.search(text) or CG_ACTION_VERB.search(text):
        return False
    no_amounts = _cg_re.sub(r'[0-9]+(?:\.[0-9]+)?\s*(?:kw|KW|亿元|万元|亿|万|[eEwWkK])(?![A-Za-z])', ' ', text)
    return not _cg_re.search(r'[0-9]+\.[0-9]+|[0-9]+\s*%|bp', no_amounts)


def cg_detect_proposal(message, state, engine):
    """Return {'inquiry_id', 'terms', 'kind', 'proposer_direction', 'proposer_id'} or None."""
    raw = cg_strip_broker(message.get('raw_text') or '')
    if not raw or not CG_PROPOSAL_QUESTION.search(raw) or not CG_NUMERIC.search(raw) or CG_NEW_REQUEST.search(raw):
        return None
    if _cg_re.match(r'^\s*\[withdraw msg\]', raw, _cg_re.I):
        return None
    active = [i for i in (state or {}).get('inquiries', []) if i.get('status') != 'cancelled']
    if not active:
        return None
    try:
        rates = list(dict.fromkeys(engine['_rates'](raw)))
        amounts = list(dict.fromkeys(engine['_amounts'](raw)))
        tenors = list(engine['_source_tenors'](raw))
    except Exception:  # noqa: BLE001 - unparsable text is not a proposal
        return None
    if len(rates) > 1 or len(amounts) > 1 or len(tenors) > 1:
        return None
    # target: single active inquiry, or the unique one named by account / tenor, or the focus for "这笔"
    named = [i for i in active if any(isinstance((i.get('fields') or {}).get(k), str) and (i.get('fields') or {}).get(k) and i['fields'][k] in raw
                                      for k in ('our_account_raw', 'counterparty_account_raw'))]
    if len(active) == 1:
        target = active[0]
    elif len(named) == 1:
        target = named[0]
    elif tenors and len([i for i in active if (i.get('fields') or {}).get('tenor') == tenors[0]]) == 1 and not _cg_re.search(r'改|换|更正', raw):
        target = next(i for i in active if (i.get('fields') or {}).get('tenor') == tenors[0])
    elif _cg_re.search(r'这笔|本笔|该笔', raw) and any(i.get('inquiry_id') == (state or {}).get('focus_id') for i in active):
        target = next(i for i in active if i.get('inquiry_id') == state.get('focus_id'))
    else:
        return None
    fields = target.get('fields') or {}
    terms = {}
    if rates:
        terms['rate_pct'] = float(rates[0])
    elif not amounts and not tenors:
        short = CG_RATE_SHORTHAND.match(raw)
        base = fields.get('rate_pct')
        if short and isinstance(base, (int, float)) and not isinstance(base, bool):
            terms['rate_pct'] = round(int(base) + int(short.group(1)) / 100.0, 4)
    if amounts:
        terms['amount_wan'] = float(amounts[0])
    if tenors:
        terms['tenor'] = tenors[0]
    if not terms:
        return None
    # Only a change to an ESTABLISHED term waits for an answer. When a term is still empty or under
    # negotiation, the question is the proposer's own offer and is written at once (as without "可以吗").
    for key in terms:
        if fields.get(key) is None or (key == 'rate_pct' and target.get('price_under_negotiation')):
            return None
    changed = {k: v for k, v in terms.items() if fields.get(k) != v and not (isinstance(v, float) and isinstance(fields.get(k), (int, float)) and abs(fields[k] - v) < 1e-9)}
    return {'inquiry_id': target.get('inquiry_id'), 'terms': terms, 'changed_terms': changed,
            'kind': 'modification' if changed else 'deal',
            'proposer_direction': message.get('message_direction'), 'proposer_id': message.get('sender_id'),
            'message_id': message.get('message_id')}
