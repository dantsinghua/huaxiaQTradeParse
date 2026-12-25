"""Evidence-bound conversation reducer for local Dify; no I/O or chat sending."""
import copy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import math
import re
import unicodedata

if 'amount_expression_spans' not in globals():
    from huaxia.amount_expression import AMOUNT_NUMBER_PATTERN, MONEY_UNIT_PATTERN
if 'restore_workflow_object' not in globals():
    from huaxia.workflow_wire import restore_workflow_object
if 'has_explicit_own_institution_evidence' not in globals():
    from huaxia.identity import extract_identity_profile, has_explicit_own_institution_evidence

CLEAR_INSTRUCTION = re.compile(r'待定|不确定|未定|取消|清空|改为未知')
CONTEXT_FIELDS = ('our_account_raw','funding_direction','huaxia_repo_direction','tenor','amount_wan','rate_pct',
                  'counterparty_account_raw','counterparty_institution_raw','our_trader_raw','counterparty_trader_raw')
CORE_FIELDS = ('our_account_raw','funding_direction','tenor','amount_wan','rate_pct','counterparty_account_raw')
NUM = r'\d+(?:\.\d+)?'
VALUE_END = re.compile(
    r'[ \t]*(?:$|[，,；;。！!？?\n]|(?:吧|哈|啊|了)[。！!\s]*$|'
    r'(?:合计|总计|总共|金额|本金|价格|利率|期限|清算|发给|发|押|隔夜|借|出|再加|再减|其余|其他))')
_SETTLE_DATE = (r'(?:(?:\d{4}[-/.年])?(?:1[0-2]|0?[1-9])[-/.月](?:3[01]|[12]\d|0?[1-9])日?'
                r'|\d{8})(?![\d.])')
SETTLEMENT_PREFIX = (
    r'(?<![0-9A-Za-z.])(?:T|[今明][天日]|(?:清算日?|交收日?|结算日?|起息日?)(?:(?:改|调整)[成为到]?|调[为到至]?)?|'
    + _SETTLE_DATE + r')\s*')
SETTLEMENT_TERM = re.compile(SETTLEMENT_PREFIX + r'\+\s*[01](?![0-9A-Za-z.]|\s*(?:万|亿|元|bp))', re.I)
# 先屏蔽整段清算和不支持的期限表达式，不能把未支持的 T+N 当作金额增量（不含小数加总式如 5.24+1.25+10亿）。
SETTLEMENT_SPAN = re.compile(
    SETTLEMENT_PREFIX + r'[+\-]\s*\d+(?![0-9A-Za-z.+＋]|\s*(?:[+＋]|kw|k|w|e|万|亿|元|bp))',
    re.I,
)
UNSUPPORTED_TENOR = re.compile(r'(?<![\d.])' + NUM + r'\s*(?:个\s*)?(?:周|星期|礼拜|年(?!化|利率)|工作日|交易日|自然日|[yY]\b)')
UNITS = {'k':Decimal('1000'),'kw':Decimal('1000'),'w':Decimal('1'),'e':Decimal('10000'),
         '万':Decimal('1'),'万元':Decimal('1'),'亿':Decimal('10000'),'亿元':Decimal('10000'),'元':Decimal('.0001')}
UNITS.update({'千万': Decimal(1000), '千万元': Decimal(1000), '百万': Decimal(100), '百万元': Decimal(100), '个亿': Decimal(10000)})
_SUM_UNIT = MONEY_UNIT_PATTERN
_AMOUNT_SUM_RE = re.compile(
    r'(?<![\d.])(?:' + AMOUNT_NUMBER_PATTERN + r'(?:[ \t]*' + _SUM_UNIT + r'(?![A-Za-z0-9]))?)'
    r'(?:(?:[ \t]*[+＋])+[ \t]*' + AMOUNT_NUMBER_PATTERN + r'(?:[ \t]*' + _SUM_UNIT + r'(?![A-Za-z0-9]))?)+',
    re.I,
)
_NEGATED_DIR_PHRASE_RE = re.compile(
    r'(?:不(?:能|再|要|会|愿|想|做|用|可|敢|打算|准备)|没(?:法|办法|有办法|能力)|无法|别|无需|拒绝|禁止|暂不|先不|停止|取消)\s*'
    r'(?:正回购|逆回购|出借|借出|融入|融出|借|出|收)|'
    r'(?:出借|借出|融入|融出|借|出)\s*不(?:到|了|出去|去|成|下来|出来|动|行|着)|'
    r'(?:借不出|融不出|收不到|收不了)'
)
_SETTLE_EXPLICIT_RE = re.compile(
    r'(?:清算日?|结算日?|交收日?|起息日?)\s*(?:更正为|改为|改成|改到|调整为|调整到|调为|调到|调至|改|[:：])?\s*'
    r'(T\s*\+\s*[01]|[今明][天日](?:\s*\+\s*[01])?|'
    + _SETTLE_DATE + r'(?:\s*\+\s*[01])?(?!\s*(?:[+\d.]|万|亿|元|%))|'
    r'\+\s*[01](?![0-9A-Za-z.]|\s*(?:万|亿|元|bp)))|'
    r'(?:更正为|改为|改成|改到|调整为|调整到|调为|调到|调至|改)\s*(\+\s*[01])(?![0-9A-Za-z.]|\s*(?:万|亿|元|bp))',
    re.I,
)


class ContextError(ValueError):
    pass


# Malformed model output (no business content can be inferred): recorded as an issue only; it never
# blocks or downgrades established inquiries (state stays at the last valid result).
MODEL_FORMAT_ERRORS = frozenset(('EVENTS_INVALID', 'EVENT_OBJECT_REQUIRED', 'EVENT_TYPE_INVALID', 'MODEL_EVENT_OBJECT_REQUIRED',
                                 'QUESTION_FIELD_INVALID', 'QUOTE_INDEX_INVALID', 'SOURCE_ID_INVALID', 'UNKNOWN_INQUIRY_FIELDS',
                                 'FIELD_NOT_SUPPORTED', 'CLEAR_FIELDS_INVALID', 'DIRECTION_SUBJECT_INVALID', 'INVALID_JSON'))


def _json(value):
    return json.loads(value) if isinstance(value,str) else copy.deepcopy(value)


def _norm(value):
    return unicodedata.normalize('NFKC',str(value or '')).strip()


def _date(message):
    try:
        value=datetime.fromisoformat(message['message_time'].replace('Z','+00:00'))
        if value.tzinfo is None:value=value.replace(tzinfo=timezone(timedelta(hours=8)))
        return value.astimezone(timezone(timedelta(hours=8))).date().isoformat()
    except (KeyError,TypeError,ValueError):raise ContextError('MESSAGE_TIME_INVALID') from None


def _instant(message):
    value=datetime.fromisoformat(message['message_time'].replace('Z','+00:00'))
    if value.tzinfo is None:value=value.replace(tzinfo=timezone(timedelta(hours=8)))
    return value.astimezone(timezone.utc)


def _scope_date(message):
    # 历史交易日由接收端按本私聊已保存的引用消息定位，不能从聊天中的日期词倒推。
    return _date(message)


def validate_deal_condition_rule(rule):
    """只有缺省或空白才读取部署口径。显式错误不得降级成宽松配置。"""
    if rule is None:
        return ''
    if isinstance(rule, str):
        mode = rule.strip().lower()
        if mode in ('', 'confirmed_or_oral', 'oral_required', 'four_elements_and_account'):
            return mode
    raise ContextError('DEAL_CONDITION_RULE_INVALID')


def validate_message(message):
    if not isinstance(message,dict):raise ContextError('MESSAGE_OBJECT_REQUIRED')
    validate_deal_condition_rule(message.get('deal_condition_rule'))
    for key in ('message_id','conversation_id','source_account_id','sender_id','message_time'):
        if not isinstance(message.get(key),str) or not message[key].strip():raise ContextError(key.upper()+'_REQUIRED')
    if message.get('message_direction') not in ('sent','received'):raise ContextError('MESSAGE_DIRECTION_INVALID')
    if not isinstance(message.get('raw_text'),str):raise ContextError('RAW_TEXT_REQUIRED')
    if len(message['raw_text'])>16000:raise ContextError('MESSAGE_TEXT_TOO_LONG')
    _date(message)
    return message


def initial_state(message):
    return {'schema_version':'context-1.0','version':0,'conversation_id':message['conversation_id'],
            'source_account_id':message['source_account_id'],'business_date':_scope_date(message),'quotes':[],
            'inquiries':[],'focus_id':None,'pending_question':None,'seen_message_ids':[],
            'sources':{},'last_message_id':None,'issues':[]}


def load_state(value, message):
    state = restore_workflow_object(_json(value), 'state') if value else initial_state(message)
    if not state:
        state = initial_state(message)
    if state.get('conversation_id') != message['conversation_id'] or state.get('source_account_id') != message['source_account_id']:
        raise ContextError('CONVERSATION_SCOPE_MISMATCH')
    if state.get('business_date') != _scope_date(message) and not (message.get('reply_to_message_id')
            or message.get('reply_reference') or isinstance(message.get('reply_snapshot'), dict)
            and message['reply_snapshot'].get('message_id')):
        raise ContextError('BUSINESS_DATE_SCOPE_MISMATCH')
    if not isinstance(state.get('inquiries'), list) or not isinstance(state.get('quotes'), list):
        raise ContextError('STATE_SHAPE_INVALID')
    return state


def _id(prefix,message,index):
    raw=message['source_account_id']+'|'+message['conversation_id']+'|'+message['message_id']+'|'+str(index)
    return prefix+hashlib.sha256(raw.encode()).hexdigest()[:18]


def _collateral_label(value):
    return bool(isinstance(value,str) and re.fullmatch(r'(?:(?:上清|中债|银行间)?(?:利率|信用)(?:债|券)?|\S{0,16}(?:CD|存单|利率债|信用券)|AAA|AA\+?)',value.strip(),re.I))


_PRIVACY_RE = re.compile(r"验证码|登录密码|访问令牌|api[_ -]?key|secret[_ -]?key", re.I)


def _privacy_filtered(message):
    return bool(message.get("privacy_filtered") or any(
        isinstance(message.get(key), str) and _PRIVACY_RE.search(message[key])
        for key in ("raw_text", "source_raw_text", "image_transcription")))


def _model_projection(value):
    # Retained audit text is not automatically authorized as model input.
    if isinstance(value, str):
        return None if _PRIVACY_RE.search(value) else value
    if isinstance(value, dict):
        if value.get("privacy_filtered"):
            return None
        return {k: _model_projection(v) for k, v in value.items()
                if not re.search(r"password|token|secret|api[_ -]?key", k, re.I)}
    if isinstance(value, list):
        return [_model_projection(v) for v in value if not isinstance(v, dict) or not v.get("privacy_filtered")]
    return value


def _money_private_conflict(message, state, ref=None):
    """只比较已保存的私聊身份。旧态缺失 ID 时不得拿机构、联系人或会话号推测。"""
    if message.get('conversation_type') == 'group' or not isinstance(state, dict):
        return False
    src = (state.get('sources') or {}).get(ref) or {}
    known = [state.get('counterparty_id'), src.get('counterparty_id'), message.get('counterparty_id'),
             message.get('reference_counterparty_id')]
    im = message.get('im') if isinstance(message.get('im'), dict) else {}
    if im.get('peer_id'):
        known.append(im['peer_id'])
    if not state.get('counterparty_id'):
        known.extend(v.get('counterparty_id') for v in (state.get('sources') or {}).values()
                     if isinstance(v, dict) and not v.get('ignored_reason'))
    if ref:
        known.extend(doc.get('counterparty_id') for doc in state.get('collateral_records') or []
                     if ref in (doc.get('source_message_ids') or []))
    for key in ('reply_reference', 'reply_snapshot'):
        if isinstance(message.get(key), dict):
            known.append(message[key].get('counterparty_id'))
    ids = {str(v).strip() for v in known if v is not None and str(v).strip()}
    if message.get('message_direction') == 'received':
        # 原生私聊的 user_id 是实际发言账号；企点采集以 sender_id 为准，不能拿会话号代替。
        if im.get('user_id'):
            ids.add(str(im['user_id']).strip())
        sender = str(message.get('sender_id') or '').strip()
        display = (message.get('sender_id_is_display_name') is True
                   and sender == str(message.get('sender_name') or '').strip()
                   and sender == str(message.get('counterparty_name') or '').strip())
        if sender and not display:
            ids.add(sender)
    return len(ids) > 1


def _record_source(state, message, *, bind_peer=True):
    source = {k: message.get(k) for k in ("message_id", "sender_id", "message_direction", "message_time", "raw_text", "conversation_id", "source_account_id", "source_text_complete", "source_raw_text", "reply_to_message_id", "reply_reference", "target_quote_id")}
    if type(message.get('target_ordinal')) is int and message['target_ordinal'] > 0:
        source['target_ordinal'] = message['target_ordinal']
    if (bind_peer and message.get('counterparty_id') and message.get('conversation_type') != 'group'
            and message.get('source_text_complete') is not False and not _privacy_filtered(message)):
        source['counterparty_id'] = message['counterparty_id']
        state.setdefault('counterparty_id', message['counterparty_id'])
    for opt_k in ("ocr_text_raw", "ocr_text_normalized", "transcription", "conversation_type", "source_sequence",
                  "target_record_id", "collateral_record_id", "list_revision", "historical_reference_id",
                  "reference_source_account_id", "reference_conversation_id", "reference_counterparty_id"):
        if message.get(opt_k) is not None:
            source[opt_k] = message.get(opt_k)
    if message.get('reply_snapshot'):
        source['snapshot_digest'] = hashlib.sha256(json.dumps(
            message['reply_snapshot'], ensure_ascii=False, sort_keys=True).encode()).hexdigest()
    if _privacy_filtered(message):
        source["privacy_filtered"] = True
    state.setdefault("sources", {})[message["message_id"]] = source


def _source_texts(state, message, source_ids):
    if not isinstance(source_ids, list) or not source_ids:
        raise ContextError('FIELD_SOURCE_REQUIRED')
    sources = []
    for mid in source_ids:
        if not isinstance(mid, str):
            raise ContextError('SOURCE_ID_INVALID')
        source = message if mid == message['message_id'] else state.get('sources', {}).get(mid)
        if not source or (mid != message['message_id'] and source.get('diagnostic_only')):
            raise ContextError('SOURCE_NOT_AVAILABLE')
        if source.get('conversation_id') != message['conversation_id'] or source.get('source_account_id') != message['source_account_id']:
            raise ContextError('CROSS_CONVERSATION_SOURCE')
        if _date(source) not in (state['business_date'], _date(message)) and not (message.get('reply_to_message_id') or message.get('reply_reference')):
            raise ContextError('CROSS_DATE_SOURCE')
        if _instant(source) > _instant(message):
            raise ContextError('FUTURE_SOURCE_REFUSED')
        if message.get('conversation_type') == 'group' and message['message_direction'] == 'received' and (source['message_direction'] == 'received') and (source['sender_id'] != message['sender_id']):
            raise ContextError('OTHER_GROUP_PARTICIPANT_SOURCE')
        if _privacy_filtered(source):
            raise ContextError("PRIVATE_SOURCE_NOT_USABLE")
        sources.append(source)
    return sources


def _tenor(raw):
    s=_norm(raw).upper().replace(' ','')
    if s in ('隔夜','O/N','ON'):return '1D'
    m=re.fullmatch(r'([1-9]\d*)(D|M|天|日|个月|月)',s)
    if not m:raise ContextError('TENOR_INVALID')
    return m[1]+('M' if m[2] in ('M','月','个月') else 'D')


def _broken_tenor(text):
    """只判定单元格或行边界打断的期限，不把分隔符删除后重新组数。"""
    return bool(re.search(r'(?<!\d)0*[1-9]\d* *[^\S ]\s*(?:个月|[dDmM天日月])', _norm(text)))


def _source_tenors(text):
    text=SETTLEMENT_SPAN.sub(' ',text)
    # 日期中的月、日不是期限。金额/利率掩码还会移除合法期限，因此这里只屏蔽日期。
    text=re.sub(r'(?<!\d)(?:\d{4}\s*年\s*)?\d{1,2}\s*月\s*\d{1,2}\s*[日号]|\d{4}[-/.]\d{1,2}[-/.]\d{1,2}日?', ' ', text)
    return {_tenor(t) for t in re.findall(r'隔夜|O/N|(?<![A-Za-z])ON(?![A-Za-z])|[1-9]\d*\s*(?:个月|[dDmM天日月])',text,re.I)
            if not _broken_tenor(t)}


def _financial_source(text,field):
    handler=globals().get('mask_nonfinancial_numbers')
    if handler is None:
        from huaxia.source_evidence import mask_nonfinancial_numbers as handler
    return handler(UNSUPPORTED_TENOR.sub(' ', SETTLEMENT_SPAN.sub(' ', text)), field)


def _settlement_triple_from_term(term, message):
    text = re.sub(
        r'^\s*(?:清算日?|结算日?|交收日?|起息日?)\s*(?:更正为|改为|改成|改到|改用|调整为|调整到|调为|调到|调至|改)?\s*[:：]?\s*',
        '', str(term or ''),
    ).strip()
    if not text:
        return {}
    digit = re.search(r'\+\s*([01])\s*$', text)
    values = {'settlement_speed': 'T+' + digit[1] if digit else 'T+0', 'settlement_raw': text}
    try:
        today = datetime.fromisoformat(_date(message)).date()
    except (KeyError, TypeError, ValueError, ContextError):
        return values
    head = re.sub(r'\s*\+\s*[01]\s*$', '', text)
    if re.fullmatch(r'\d{8}', head):
        head = head[:4] + '-' + head[4:6] + '-' + head[6:]
    explicit = re.fullmatch(r'(?:(\d{4})[-/.年])?(0?[1-9]|1[0-2])[-/.月](0?[1-9]|[12]\d|3[01])日?', head)
    if explicit:
        try:
            values['settlement_base_date'] = datetime(
                int(explicit[1] or today.year), int(explicit[2]), int(explicit[3])
            ).date().isoformat()
        except ValueError:
            return {}
    elif head == '' or head.upper() == 'T' or head[:1] in ('今', '明'):
        values['settlement_base_date'] = (today + timedelta(days=int(head.startswith('明')))).isoformat()
    return values


def extract_settlement_triple(text, message):
    """统一提取清算三元组 (settlement_speed, settlement_raw, settlement_base_date)。"""
    norm = _norm(text)
    if not norm:
        return {}
    m = SETTLEMENT_TERM.search(norm)
    if m:
        return _settlement_triple_from_term(m[0], message)
    m2 = _SETTLE_EXPLICIT_RE.search(norm)
    if m2:
        return _settlement_triple_from_term(m2[1] or m2[2], message)
    return {}


def _money_numeric_source(text):
    raw = unicodedata.normalize('NFKC', str(text or ''))
    for pattern in (UNSUPPORTED_TENOR, SETTLEMENT_SPAN):
        raw = pattern.sub(lambda m: ' ' * len(m[0]), raw)
    return raw


def _amount_sum_spans(text):
    """与来源校验共用整段金额坐标，拒绝区间也包括非法分组与缺项。"""
    handler = globals().get('financial_amount_spans')
    if handler is None:
        from huaxia.source_evidence import financial_amount_spans as handler
    valid, rejected = handler(_money_numeric_source(text))
    return [item for item in valid if len(item[3]) > 1], rejected


def _amount_sums(text):
    return _amount_sum_spans(text)[0]


def _money_numbers(text, field):
    handler = globals().get('numeric_source_values')
    if handler is None:
        from huaxia.source_evidence import numeric_source_values as handler
    return handler(_money_numeric_source(text), field, include_parts=False, contextual=True)


def _amounts(text):
    return _money_numbers(text, 'amount_wan')


def _rates(text):
    return _money_numbers(text, 'rate_pct')


def _quote_limits(text):
    conv = globals().get('chinese_amount_view')
    if conv is None:
        from huaxia.repo_rules import chinese_amount_view as conv
    src = conv(text)
    qnum = r'(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?'
    amount = qnum + r'\s*(?:kw|k|w|e|千万元?|百万元?|个亿|亿元|万元|亿|万|元)'
    unitless = r'(?:\d{1,3}(?:,\d{3})+|[5-9]\d|[1-9]\d{2,})'
    qi = r'(?:起步|起量|起(?!息|算|点|始|止|效)|以上)'
    tokens = re.findall(
        r'(?:起量|起点|最低|至少|最少)\s*[:：]?\s*(' + amount + r')'
        r'|(' + amount + r')\s*' + qi + r'|单笔\s*(' + unitless + r')\s*' + qi,
        src, re.I,
    )
    limits = [v for a, b, c in tokens for v in (_amounts(a or b) if (a or b) else _amounts(c + '万'))]
    qi_m = r'(?:起步|起量|起(?!息|算|点|始|止|效))'
    marker = bool(re.search(
        r'起量|起点|最低|至少|最少|'
        r'(?:' + amount + r'|[一二两三四五六七八九十几多]+[百千万亿]'
        r'|(?<![\d.])' + unitless + r'(?![\d.])'
        r'|单笔\s*[一二两三四五六七八九十百千万亿0-9.,]+\s*(?:kw|k|w|e|千万元?|百万元?|个亿|亿元|万元|亿|万|元)?)\s*' + qi_m,
        src, re.I,
    ))
    return {'min_ticket_wan': max(limits) if limits else None, 'unresolved_quote_conditions': marker and not limits}


def _quote_amount_eligible(quote,amount,raw=''):
    if quote.get('status') in ('cancelled','withdrawn') or quote.get('superseded_by_quote_id'):return False
    # Conditional expressions are displayable facts, not an unconditional base
    # price. A caller must evaluate the amount branch before applying that rate.
    if quote.get('condition_evaluation_required'):return False
    if quote.get('unresolved_quote_conditions'):return False
    if quote.get('independent_offer'):
        eligible = globals().get('qc_tier_eligible')
        if eligible is None:
            from huaxia.quote_conditions import qc_tier_eligible as eligible
        if not eligible(quote['fields'], amount, raw):
            return False
    minimum=quote.get('min_ticket_wan')
    return minimum is None or (amount is not None and not isinstance(amount,bool) and amount>=minimum)


def _quote_side_eligible(quote, inquiry, state, message=None):
    f_dir = inquiry['fields'].get('funding_direction')
    q_dir = quote.get('message_direction')
    if q_dir != ('sent' if f_dir == '借' else 'received'):
        return True
    creator_mid = inquiry.get('created_message_id')
    creator_src = (state.get('sources') or {}).get(creator_mid) if creator_mid else None
    creator_dir = (creator_src.get('message_direction') if isinstance(creator_src, dict)
                   else (message.get('message_direction') if isinstance(message, dict) else None))
    return bool(creator_dir and q_dir != creator_dir)


def _pledge_evidence(inquiry, state, message=None):
    """选已绑定询价最近一次明示的押品，金额和报户短句不能冲掉原有押品限制。"""
    mid = inquiry.get('pledge_message_id') or inquiry.get('created_message_id')
    source = message if message and message.get('message_id') == mid else (state.get('sources') or {}).get(mid)
    if not source or source.get('source_text_complete') is False:
        return ''
    return source.get('raw_text') or ''


def _update_quote_pledge(inquiry, quote, message):
    """有效档位的条件只由本轮明示承接、修改更新。保留原话来源以便后续重新校验。"""
    if not quote or not quote.get('independent_offer') or message.get('source_text_complete') is False:
        return False
    required = quote.get('fields') or {}
    if not (required.get('collateral_types') or required.get('rating_requirement_raw')):
        return False
    raw = message.get('raw_text') or ''
    if not re.search(r'[押压]|评级|(?:改|换)(?:成|为)?(?:利率债|信用债|存单|国债|政金债)', raw):
        return False
    terms = globals().get('qc_pledge_terms')
    if terms is None:
        from huaxia.quote_conditions import qc_pledge_terms as terms
    kinds, ratings = terms(raw)
    if not (kinds or ratings or re.search(r'不(?:能|再|想|可|用)?[押压]|改押|换押', raw)):
        return False
    mid = message['message_id']
    inquiry['pledge_message_id'] = mid
    source = inquiry.setdefault('field_sources', {})
    fields = inquiry['fields']
    negative = bool(re.search(r'不(?:能|再|想|可|用)?[押压]|不收|不接受|不含|除外|不要|或者|不再用|不能用|拒绝', raw))
    for key, value in (('collateral_types', kinds), ('rating_requirement_raw', ratings[0] if len(ratings)==1 else None)):
        if value and not negative:
            fields[key] = value
            source[key] = {'kind': 'explicit', 'message_ids': [mid], 'evidence_complete': True}
        else:
            fields.pop(key, None)
            source.pop(key, None)
    return True


def _quote_price_eligible(quote,inquiry,state,message=None):
    fields=inquiry['fields']
    evidence = _pledge_evidence(inquiry, state, message)
    return (quote.get('source_text_complete') is not False and all(_proof_complete(quote['field_sources'].get(k,{}),state) for k in ('funding_direction','tenor','rate_pct')) and _quote_amount_eligible(quote,fields.get('amount_wan'),evidence) and
            quote['fields'].get('tenor')==fields.get('tenor') and quote['fields'].get('funding_direction')==fields.get('funding_direction') and
            _quote_side_eligible(quote,inquiry,state) and
            (not inquiry.get('counterparty_sender_id') or quote['message_direction']=='sent' or quote['sender_id']==inquiry['counterparty_sender_id']))


def _number(value,key):
    if isinstance(value,bool) or not isinstance(value,(int,float)):
        raise ContextError(key.upper()+'_NOT_NUMBER')
    try:finite=math.isfinite(value)
    except OverflowError:finite=False
    if (not finite or value < 0 or (key == 'amount_wan' and value <= 0)
            or (key == 'rate_pct' and value > 100)):
        raise ContextError(key.upper() + '_OUT_OF_RANGE')


_RELATIVE_VALUE = re.compile(
    r'(?:负|[-－−﹣~～])\s*\d+(?:\.\d+)?\s*(?:kw|[kwe]|亿元?|万元?|元|[%％])'
    r'|(?:负|[-－−﹣])\s*\d+\.\d+'
    r'|(?:至少|最[多少高低]|大约|大概|不[超低少多]于?|约|起量|下限|上限|限额|超过|不满)\s*[:：]?\s*\d'
    r'|(?<![\d.])\d+(?:\.\d+)?(?:\s*(?:kw|[kwe]|亿元?|万元?|元|[%％]))?\s*'
    r'(?:以上|以下|以内|左右|上下|附近|起(?:步|量|做|借|(?!息|算|点|始|止|效))|[至到~～—-]\s*\d|或(?:者)?\s*\d|还是\s*\d)', re.I)


def _exact_money_terms(raw, amounts=(), rates=()):
    """校验报价提议或清单行。区间、门槛、带符号以及非正数或无单位低于 1 万的量价不能当作精确值。"""
    raw_nc = re.sub(r'(?<=\d),(?=\d{3}(?:\D|$))', '', str(raw or ''))
    if _RELATIVE_VALUE.search(SETTLEMENT_SPAN.sub(' ', raw_nc)):
        return False
    _, rejected_sums = _amount_sum_spans(raw)
    if rejected_sums:
        return False
    s = _financial_source(raw_nc, 'amount_wan')
    for m in re.finditer(r'(?<![\d.])(' + NUM + r')\s*(?:(kw|k|w|e)(?![A-Za-z0-9])|(亿元|万元|亿|万|元))', s, re.I):
        if float(Decimal(m[1]) * UNITS[(m[2] or m[3]).lower()]) <= 0:
            return False
    try:
        for value in amounts:
            _number(value, 'amount_wan')
        for value in rates:
            _number(value, 'rate_pct')
    except ContextError:
        return False
    return True


def _proof_complete(proof, state):
    if not isinstance(proof, dict) or proof.get("evidence_complete") is False:
        return False
    ids = proof.get("message_ids")
    if not isinstance(ids, list) or not ids or any(not isinstance(mid, str) or not mid for mid in ids):
        return False
    for mid in ids:
        source = state.get("sources", {}).get(mid)
        if not isinstance(source, dict) or not source or source.get("source_text_complete") is False or _privacy_filtered(source):
            return False
        if any(state.get(k) is not None and source.get(k) != state[k] for k in ("source_account_id", "conversation_id")):
            return False
    return True


def _shorthand_basis(state,message, *, inquiry=None):
    candidates=[]
    related=[]
    rows=[q for q in state.get('quotes',[]) if q.get('source_text_complete') is not False]+state.get('inquiries',[])
    for row in rows:
        price=row.get('fields',{}).get('rate_pct');proof=row.get('field_sources',{}).get('rate_pct',{})
        if price is None or not _proof_complete(proof,state):continue
        for mid in proof.get('message_ids',[]):
            source=state.get('sources',{}).get(mid)
            if not source or _instant(source)>_instant(message):continue
            if message.get('conversation_type')=='group' and message['message_direction']=='received' and source['message_direction']=='received' and source['sender_id']!=message['sender_id']:continue
            if not any(int(value)==int(price) for value in _rates(source['raw_text'])):
                continue
            candidate = (int(price),mid,_instant(source))
            candidates.append(candidate)
            if (inquiry is not None and row.get('quote_id')
                    and row.get('sender_id') == message.get('sender_id')
                    and row.get('message_direction') == message.get('message_direction')
                    and row.get('review_status') != 'needs_clarification'
                    and _quote_price_eligible(row, inquiry, state)):
                related.append(candidate)
    if len({c[0] for c in candidates})!=1:return None
    # 议价中的简写承价须有同一发言方、期限、方向及适用金额的行情作证，不能拿别笔的价作来源。
    if inquiry is not None:
        if not related:return None
        candidates=related
    base,mid,_=max(candidates,key=lambda c:c[2]);return base,mid


def _explicit_quote_reprice(raw):
    return bool(re.fullmatch(r'\s*(?:(?:隔夜|\d+\s*(?:[dDmM天日]|个月))\s*)?(?:涨|降|改为|调整到|报)?\s*\d+\.\d+\s*%?\s*',raw))


def _direction_from_source(source,subject):
    s=_NEGATED_DIR_PHRASE_RE.sub(lambda m: ' ' * len(m.group(0)), _norm(source['raw_text']))
    # A direct receiver-directed question ("出不/借吗/出不出/借不借/有老板出.../你们出...吗/能出吗") addresses the receiver, not its sender.
    if subject in (None,'sender'):
        asked_lender=re.search(r'(?<!不)(?<!没)(?<!未)(?:有老板|谁|求)(?:能|可(?:以)?)?出出?',s)
        if asked_lender:
            return '出' if source['message_direction']=='received' else '借'
        asked=(
            re.search(r'(?:你们?|贵司|贵行)\s*(?:还)?(?:能|可(?:以)?)?(?<!不)(?<!没)(?<!未)(借出|出借|出|借)(?:不\1|吗|么|不(?=$|[\s，,。；;！？?!？]|今|明|T\+)|[^，,。；;\n]{0,20}(?:吗|么|[?？]))',s,re.I)
            or re.search(r'(?:^|[，,；;\s]|[\d万亿dDmM天日夜])(?:还)?(?:能|可(?:以)?)?(?<!不)(?<!没)(?<!未)(借出|出借|出|借)(?:不\1|吗|么|不(?=$|[\s，,。；;！？?!？]|今|明|T\+))',s,re.I)
            or re.search(r'(?:^|[，,；;\s]|[\d万亿dDmM天日夜])(?:还(?:能|可(?:以)?)?|能|可(?:以)?)(借出|出借|出|借)[^，,。；;\n]{0,20}(?:吗|么|[?？])',s,re.I)
        )
        if asked and not re.search(r'(?:我方|本方|我们|我)\s*$',s[:asked.start()]):
            tok=asked[1]
            value='出' if tok in ('出','借出','出借') else '借'
            return value if source['message_direction']=='received' else ('出' if value=='借' else '借')
    directions=[]
    if re.search(r'(?<!不)(?<!没)(?<!未)(?<!非)正回购|(?<!不)(?<!没)(?<!未)(?<!出)借(?!出|期)|(?<!不)(?<!没)(?<!未)融入|(?:^|[\s，,；;])收(?=$|\s|资金|隔夜|O/N|ON(?![A-Za-z])|国股|信用|大?整量|\d)',s,re.I):directions.append('借')
    if re.search(r'(?<!不)(?<!没)(?<!未)(?<!非)逆回购|(?<!不)(?<!没)(?<!未)借出|(?<!不)(?<!没)(?<!未)出借|(?<!不)(?<!没)(?<!未)(?<!发)(?<!借)(?<!融)出(?=$|\s|给|隔夜|O/N|ON(?![A-Za-z])|资金|宽松|整量|存单|信用|利率|上清|中债|在账|在库|国股|地方|二级|社保|货币|早还|CD|\d)|(?<!不)(?<!没)(?<!未)融出',s,re.I):directions.append('出')
    if (not directions and re.search(r'(?<![不没未发卖支输退融])出(?:一点|点|一些|些|部分|少量|大额|小额|短|长|几|大|小)', s)
            and _source_tenors(s) and _rates(s) and not re.search(r'[?？]|吗|能否|假如|如果|不出|没出|取消|撤', s)):
        directions.append('出')
    if not directions:return None
    if len(set(directions))!=1:return None
    value=directions[0]
    profile=extract_identity_profile(source)
    local=source['message_direction']=='sent'
    if subject=='local':
        if local:
            if not (re.search(r'本方|我方',s) or has_explicit_own_institution_evidence(s,profile)):
                raise ContextError('LOCAL_SUBJECT_WITHOUT_EVIDENCE')
        else:
            subject_of = globals().get('_fb_dir_subject')
            if subject_of is None:
                from huaxia.funding_blocks import _fb_dir_subject as subject_of
            own_kv = re.search(r'本方(?:账户|户)\s*[:：]\s*([^\n;；]+)', s)
            formal_own = bool(
                own_kv and re.search(r'方向\s*[:：]', s)
                and has_explicit_own_institution_evidence(own_kv[1], profile)
            )
            if not formal_own and subject_of(s, source) != 'local':
                raise ContextError('LOCAL_SUBJECT_WITHOUT_EVIDENCE')
        local=True
    elif subject=='counterparty':
        if not re.search(r'对方|对手|你|贵司|贵行|出吗|出不',s):raise ContextError('COUNTERPARTY_SUBJECT_WITHOUT_EVIDENCE')
        local=False
    elif subject not in (None,'sender'):raise ContextError('DIRECTION_SUBJECT_INVALID')
    return value if local else ('出' if value=='借' else '借')


def _check_field(key,value,sources,state,inquiry,event):
    if key == 'rate_pct':
        # 待核行情可以作为文字上下文，不能成为利率字段的数值依据。
        sources = [s for s in sources if not s.get('rate_requires_review')]
        if not sources:
            raise ContextError('RATE_REQUIRES_REVIEW')
    text='\n'.join(s['raw_text'] for s in sources)
    if key.endswith('_raw'):
        if not isinstance(value,str) or not value.strip() or len(value)>200:raise ContextError('ENTITY_VALUE_INVALID')
        if _norm(value) not in _norm(text):raise ContextError('ENTITY_NOT_IN_SOURCE')
        return value.strip()
    if key=='tenor':
        value=_tenor(value)
        if value not in _source_tenors(text):raise ContextError('TENOR_NOT_IN_SOURCE')
        return value
    if key=='funding_direction':
        if value not in ('借','出'):raise ContextError('DIRECTION_INVALID')
        grounded=[_direction_from_source(s,event.get('direction_subject','sender')) for s in sources]
        if value not in grounded:raise ContextError('LOCAL_DIRECTION_NOT_GROUNDED')
        return value
    if key in ('amount_wan','rate_pct'):
        _number(value,key)
        values=_amounts(text) if key=='amount_wan' else _rates(text)
        if key=='rate_pct':
            shorthand=re.search(r'^\s*(\d{2})\s*(?:给你|给吧|给|就按)',text)
            if shorthand:
                basis=_shorthand_basis(state,sources[0])
                if basis:values.append(basis[0]+int(shorthand[1])/100)
        if key=='amount_wan' and re.fullmatch(r'\s*\d+\s*[?？]?\s*',text) and not re.fullmatch(r'\s*1{1,6}\s*[?？]?\s*',text):
            pending=state.get('pending_question') or {}
            if pending.get('question_field')=='amount_wan' and pending.get('target_id')==inquiry.get('inquiry_id'):
                values.append(float(re.search(r'\d+',text)[0]))
        if not any(abs(value-x)<1e-8 for x in values):raise ContextError(key.upper()+'_NOT_IN_SOURCE')
        # 仅在数值严格相等时采用原文解析器的数值类型，避免等价的整数和浮点建议产生不同快照。
        return next((x for x in values if x == value), value)
    raise ContextError('FIELD_NOT_SUPPORTED')


def _inquiry(state,target):
    found=[x for x in state['inquiries'] if x['inquiry_id']==target]
    if len(found)!=1:raise ContextError('EXACT_INQUIRY_TARGET_REQUIRED')
    return found[0]


def _missing(fields):
    required=['our_account_raw','funding_direction','tenor','amount_wan','rate_pct']
    if fields.get('funding_direction')=='借':required.append('counterparty_account_raw')
    return [k for k in required if fields.get(k) is None or fields.get(k)=='']


def _confirm(inquiry):
    inquiry['missing_fields']=_missing(inquiry['fields'])
    if inquiry.get('status')=='cancelled':return
    if inquiry.get('issues'):inquiry['status']='needs_clarification'
    elif inquiry['missing_fields']:inquiry['status']='draft'
    else:inquiry['status']='confirmed'
    inquiry['confirmation_scope']='parsed_terms_not_executed_trade'


def _mark_quote_validity(inquiry, before):
    """失效继承价不再从历史快照恢复。新明确价格或重新满足条件后才恢复。"""
    proof = before.get('field_sources', {}).get('rate_pct') or {}
    fields = inquiry['fields']
    if fields.get('rate_pct') is not None:
        inquiry.pop('inherited_price_invalid', None)
        inquiry['issues'] = [x for x in inquiry.get('issues', []) if x != 'QUOTE_CONDITIONS_UNMET']
    elif proof.get('kind') == 'matched_quote' and 'QUOTE_CONDITIONS_UNMET' in inquiry.get('issues', []):
        inquiry['inherited_price_invalid'] = True
        # 失效期间对外不带来源编号，内部仍需原档来复核下一次改量。
        if proof.get('quote_id'):
            inquiry['source_quote_id'] = proof['quote_id']


def _interrupted_quote_refs(state, message):
    """同一单聊最近一次停报或否定前的报价不再作为新询价的价格与方向依据。"""
    if not state.get('quotes') or message.get('conversation_type') == 'group':
        return set()
    interrupted = globals().get('FB_OFFER_INTERRUPTED')
    if interrupted is None:
        from huaxia.funding_blocks import FB_OFFER_INTERRUPTED as interrupted
    negated = globals().get('CG_NEGATED')
    if negated is None:
        from huaxia.context_guards import CG_NEGATED as negated
    ordinal = globals().get('CG_ORDINAL')
    if ordinal is None:
        from huaxia.context_guards import CG_ORDINAL as ordinal
    order = state.get('seen_message_ids') or []
    sources = state.get('sources') or {}
    # 正反问和询问剩余额度不等于停报。在某一期限停报不影响其他期限。
    halted_at = {}
    halted_origins = set()
    for index, mid in enumerate(order):
        source = sources.get(mid) or {}
        if source.get('collateral_only'):
            continue
        if source.get('halted_offer_message_id'):
            halted_origins.add(source['halted_offer_message_id'])
            continue
        # 定位到档位的撤销已按 quote_id 记账。未通过归属校验的请求也不能变成整组停报。
        if source.get('quote_withdrawal_checked'):
            continue
        text = source.get('raw_text') or ''
        if not (interrupted.search(text) or negated.search(text)
                or re.search(r'先不|不做|不融|不放|已停|停止|结束|撤销|取消|作废|无效|已满|不用了|另议', text)):
            continue
        # 单档拒绝、撤单或待核不能扩展成同一消息下其他报价的停报事实。
        if (source.get('target_quote_id') or source.get('target_ordinal') is not None
                or ordinal.search(text) or re.search(r'[这那]档', text)):
            continue
        if re.search(r'撤|取消|作废', text):
            reply = source.get('reply_reference')
            ref = source.get('reply_to_message_id') or (reply.get('message_id') if isinstance(reply, dict) else None)
            linked = (state.get('message_quote_links') or {}).get(ref) if isinstance(ref, str) else []
            if any((state.get('business_quotes') or {}).get(k, {}).get('entity_type') == 'inquiry'
                   for k in linked or []):
                continue
        for clause in re.split(r'[\n，,；;。！!]', text):
            if re.search(r'(?:吗|么|呢|[?？])\s*[~～]*\s*$|(?:撤销|作废|取消)\s*成交|成交\s*(?:撤销|作废|取消)', clause):
                continue
            plain = re.sub(r'有没有|借不借|出不出|放不放|做不做|收不收|要不要|能不能|是不是', '', clause)
            if not (interrupted.search(plain) or negated.search(plain)
                    or re.search(r'先不|不做|不融|不放|已停|停止|结束|撤销|取消|作废|无效|已满|不用了|另议', plain)):
                continue
            for term in _source_tenors(plain) or (None,):
                halted_at[term] = index
    if not halted_at and not halted_origins:
        return set()
    ranks = {mid: i for i, mid in enumerate(order)}
    closed = set()
    for quote in state['quotes']:
        source = quote.get('source_message_id')
        term = (quote.get('fields') or {}).get('tenor')
        threshold = max(halted_at.get(term, -1), halted_at.get(None, -1))
        if source in halted_origins or (threshold >= 0 and ranks.get(source, -1) <= threshold):
            closed.update(x for x in (quote.get('quote_id'), quote.get('business_quote_id'), source) if x)
    return closed


def _quote_inheritance(state,inquiry,message):
    f=inquiry['fields']
    if inquiry.get('price_under_negotiation') or f.get('rate_pct') is not None or not f.get('tenor') or not f.get('funding_direction'):return
    closed = _interrupted_quote_refs(state, message)
    quotes=[q for q in state['quotes'] if q.get('quote_id') not in closed and q.get('status') not in ('cancelled', 'withdrawn')
            and not q.get('superseded_by_quote_id') and q.get('review_status') != 'needs_clarification' and q.get('source_text_complete') is not False and all(_proof_complete(q['field_sources'].get(k,{}),state) for k in ('funding_direction','tenor','rate_pct')) and q['fields'].get('tenor')==f['tenor'] and
            q['fields'].get('funding_direction')==f['funding_direction'] and q['fields'].get('rate_pct') is not None and
            _instant(q)<=_instant(message) and _quote_side_eligible(q,inquiry,state,message) and
            (not inquiry.get('counterparty_sender_id') or q['message_direction']=='sent' or q['sender_id']==inquiry['counterparty_sender_id'])]
    # 引用一档后，后续报量、调整量也只能沿用该档。不能转去最近一张同期限行情取价。
    quote_id = inquiry.get('source_quote_id')
    if quote_id:
        # 原报价同组明确列了不同期限。接量方紧接着表明“某期限吧”时，只能选同组唯一有效的该期限档。
        # 普通改量、换押品和另起报价一律不能借此换档。
        if (inquiry.get('status') == 'draft' and not inquiry.get('issues')
                and inquiry.get('created_message_id') == state.get('last_message_id')
                and not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id',
                                                     'target_ordinal', 'reply_snapshot'))
                and re.fullmatch(r'\s*(?:隔夜|O/N|ON|[1-9]\d{0,2}\s*(?:[DM天日]|个月))\s*吧[~～。!！\s]*',
                                 message.get('raw_text') or '', re.I)):
            origin = next((q for q in state['quotes'] if q.get('quote_id') == quote_id), None)
            request = state.get('sources', {}).get(inquiry['created_message_id']) or {}
            if (origin and origin['fields'].get('tenor') != f['tenor'] and not origin.get('independent_offer')
                    and origin.get('version', 1) == inquiry.get('source_quote_version', 1)
                    and quote_id not in closed and origin.get('status') not in ('cancelled','withdrawn')
                    and not origin.get('superseded_by_quote_id') and not origin.get('condition_evaluation_required')
                    and request.get('sender_id') == message['sender_id']
                    and request.get('message_direction') == message['message_direction'] != origin.get('message_direction')):
                peers = [q for q in quotes if q.get('source_message_id') == origin.get('source_message_id')
                         and not q.get('independent_offer') and q.get('sender_id') == origin.get('sender_id')
                         and _quote_amount_eligible(q, f.get('amount_wan'), _pledge_evidence(inquiry, state, message))]
                if len(peers) == 1 and all(_instant(q) <= _instant(peers[0]) for q in quotes):
                    quote_id = peers[0]['quote_id']
        quotes = [q for q in quotes if q.get('quote_id') == quote_id]
    elif inquiry.get('created_message_id') == message.get('message_id'):
        reference = globals().get('am_reference')
        if reference is None:
            from huaxia.context_amendments import am_reference as reference
        ref, _, error = reference(message)
        if error:
            return
        qids = set(state.get('message_quote_links', {}).get(ref, []))
        if isinstance(message.get('target_quote_id'), str) and message.get('target_quote_id'):
            qids = {message['target_quote_id']}
        if qids and any(q['quote_id'] in qids for q in state['quotes']):
            quotes = [q for q in quotes if q['quote_id'] in qids]
    evidence = _pledge_evidence(inquiry, state, message)
    eligible=[q for q in quotes if _quote_amount_eligible(q,f.get('amount_wan'),evidence)]
    if (quote_id or quotes) and not eligible:
        if 'QUOTE_CONDITIONS_UNMET' not in inquiry.setdefault('issues',[]):inquiry['issues'].append('QUOTE_CONDITIONS_UNMET')
    if eligible:inquiry['issues']=[x for x in inquiry.get('issues',[]) if x!='QUOTE_CONDITIONS_UNMET']
    quotes=eligible
    # Counterparty offers for local borrowing; local offers for local lending.
    if not quotes:return
    if message.get('conversation_type')=='group' and not inquiry.get('counterparty_sender_id') and len({q['sender_id'] for q in quotes if q['message_direction']=='received'})>1:
        inquiry.setdefault('issues',[]).append('AMBIGUOUS_GROUP_COUNTERPARTY');return
    latest=max(_instant(q) for q in quotes)
    recent=[q for q in quotes if _instant(q)==latest]
    if len({q['fields']['rate_pct'] for q in recent})!=1:
        inquiry.setdefault('issues',[]).append('AMBIGUOUS_QUOTE_PRICE');return
    q=recent[-1]
    inquiry.update(source_quote_id=q['quote_id'], source_quote_version=q.get('version', 1))
    if q.get('independent_offer'):
        _update_quote_pledge(inquiry, q, message)
    f['rate_pct']=q['fields']['rate_pct']
    inquiry['field_sources']['rate_pct']={'message_ids':[q['source_message_id']],'kind':'matched_quote',
                                          'quote_id':q['quote_id'],'quote_version':q.get('version', 1)}
    if q['message_direction']=='received' and not inquiry.get('counterparty_sender_id'):
        inquiry['counterparty_sender_id']=q['sender_id']


INHERITABLE_FIELDS = ('tenor', 'funding_direction', 'our_account_raw', 'counterparty_account_raw', 'counterparty_institution_raw',
                      'our_trader_raw', 'counterparty_trader_raw')


def _stated_values(key, source, event):
    """Values a message states for a carried-over field (None: the message says nothing about it)."""
    raw = source.get('raw_text') or ''
    if key == 'tenor':
        try:
            return _source_tenors(raw) or None
        except ContextError:
            return None
    if key == 'funding_direction':
        try:
            value = _direction_from_source(source, event.get('direction_subject', 'sender') if isinstance(event, dict) else 'sender')
        except ContextError:
            return None
        return {value} if value else None
    return None


def _inherited_source(state, message, key, value, event, foreign, event_tenor=None):
    """Most recent same-conversation prior message (last 16) that states a carried-over term.

    Only the most recent message that says anything about the field counts, and it must state exactly
    this value: a later different tenor/direction makes the carry-over ambiguous (no inheritance)."""
    for mid in reversed(list(state.get('seen_message_ids', []))[-16:]):
        if mid == message['message_id'] or mid in foreign:
            continue
        source = state.get('sources', {}).get(mid)
        if not source or _privacy_filtered(source) or source.get('source_text_complete') is False:
            continue
        if source.get('conversation_id') != message['conversation_id'] or source.get('source_account_id') != message['source_account_id']:
            continue
        if _instant(source) > _instant(message) or _date(source) not in (state['business_date'], _date(message)):
            continue
        if message.get('conversation_type') == 'group' and message['message_direction'] == 'received' and source['message_direction'] == 'received' and source['sender_id'] != message['sender_id']:
            continue
        stated = _stated_values(key, source, event)
        if stated is not None:
            normalized = value
            if key == 'tenor':
                try:normalized = _tenor(value)
                except ContextError:return None
            if key == 'funding_direction':
                # A direction is carried over only within the same tenor ("14D涨1.62" cannot borrow a 7D direction).
                try:source_tenors = _source_tenors(source.get('raw_text') or '')
                except ContextError:source_tenors = set()
                if not event_tenor or (source_tenors and event_tenor not in source_tenors):
                    return None
            return mid if stated == {normalized} else None
        if key.endswith('_raw'):
            try:
                _check_field(key, value, [source], state, {}, event)
                return mid
            except ContextError:
                continue
    return None


def funding_lines(raw):
    """换行、分号以及同一行中重复出现的完整资金条件使用相同边界。"""
    lines = [x.strip() for x in re.split(r'[\n;；]+', raw) if x.strip()]
    if len(lines) != 1 or re.search(r'撤|改|不|假如|如果|起步|单笔|[?？]', raw):
        return lines
    clauses = re.split(
        r'(?<=[\d%％万元亿])[\s，,、]+(?=[\w（）()—–－-]{0,48}(?:借出|出借|借|出|融入|融出)\s*'
        r'(?:隔夜|O/N|ON|[1-9]\d*\s*(?:个月|[DM天日月])))', raw, flags=re.I)
    if (2 <= len(clauses) <= 40 and all(len(_source_tenors(c)) == len(_amounts(c)) == len(_rates(c)) == 1
                                       for c in clauses)):
        return clauses
    return lines


def _multi_row_source(message, fields, event):
    """同一句里有多档完整的资金条件时，用非方向字段唯一定位对应的原文行。"""
    if event.get('event_type') not in ('open', 'quote') or not fields.get('funding_direction'):
        return message
    if not fields.get('tenor') or fields.get('amount_wan') is None:
        return message
    lines = funding_lines(message['raw_text'])
    if len(lines) < 2 or _privacy_filtered(message):
        return message
    tenor = _tenor(fields['tenor'])
    accounts = [_norm(fields[k]) for k in ('our_account_raw', 'counterparty_account_raw') if fields.get(k)]
    candidates = []
    matching_terms = 0
    directions = set()
    for line in lines:
        terms, amounts, rates = _source_tenors(line), _amounts(line), _rates(line)
        row = {**message, 'raw_text': line}
        ev_subj = event.get('direction_subject', 'sender')
        try:
            direction = _direction_from_source(row, ev_subj)
        except ContextError:
            # 多行混合主语时，非本行不含 local 证据；用 sender 方向核对整条消息其余行，本行仍由 _check_field 严验。
            if ev_subj == 'local':
                direction = _direction_from_source(row, 'sender')
            else:
                raise
        # 有省略、共用表头、分拆合计或一行多价时继续按原有规则核验，不猜行。
        if not direction or len(terms) != 1 or len(amounts) != 1 or len(rates) > 1:
            return message
        directions.add(direction)
        if (tenor in terms and fields['amount_wan'] in amounts
                and (fields.get('rate_pct') is None or fields['rate_pct'] in rates)):
            matching_terms += 1
            if all(name in _norm(line) for name in accounts):
                candidates.append(row)
    if len(candidates) == 1:
        return candidates[0]
    # 仅首行给出唯一户名，后续行都直接从同方向的资金条件开始。数值仍须在同一档齐备。
    if (len(directions) == 1 and matching_terms == 1 and len(accounts) == 1
            and accounts[0] in _norm(lines[0])
            and all(re.match(r'^(?:借出|出借|借|出|融入|融出)\s*(?:隔夜|O/N|ON|[1-9]\d*\s*(?:个月|[DM天日月]))', x, re.I)
                    for x in lines[1:])):
        return message
    if len(directions) > 1 or not candidates:
        raise ContextError('LOCAL_DIRECTION_NOT_GROUNDED')
    return message


def _spoken_quote_leg(state, message, ids, tenor):
    """文字档位同样可以唯一指定报价，须由询价归属规则复核，不能相信模型传入的子档编号。"""
    select = globals().get('_target_select')
    if select is None:
        from huaxia.context_guards import CG_ORDINAL as ordinal, cg_strip_broker as strip_broker
        from huaxia.repo_parser.targets import _action_clause as action_clause, _target_select as select
    else:
        ordinal, strip_broker, action_clause = globals()['CG_ORDINAL'], globals()['cg_strip_broker'], globals()['_action_clause']
    text = action_clause(strip_broker(message['raw_text']))
    if not ordinal.search(text):
        return False
    target, error = select(message, state, text, modifying=False, taking=True)
    if error or not target or target.get('entity_type') != 'quote':
        return False
    return any(q.get('quote_id') == target['entity_id'] and q.get('source_message_id') in ids
               and q.get('message_direction') != message['message_direction']
               and q.get('source_text_complete') is not False and q.get('review_status') != 'needs_clarification'
               and q.get('fields', {}).get('tenor') == tenor for q in state.get('quotes', []))


def _restated_tenor(message, prior, fields, event):
    """同笔量价期限在本轮完整复述时，显式期限的来源不依赖模型是否重复列出该字段。"""
    tenor = prior.get('tenor')
    if (not tenor or fields.get('tenor') is not None or event.get('event_type') != 'update'
            or event.get('amount_delta_wan') or event.get('resolve_issues') or event.get('clear_fields')
            or message.get('source_text_complete') is False
            or any(prior.get(k) is None or prior[k] != fields.get(k) for k in ('amount_wan', 'rate_pct'))):
        return None
    text = message['raw_text']
    if re.search(r'[?？]|吗|如果|假如|要是|不[要做]|取消|撤回|还是|更正|调整|待定|改为', text):
        return None
    if (_source_tenors(text) == {tenor} and _amounts(text) == [prior['amount_wan']]
            and _rates(text) == [prior['rate_pct']]):
        return tenor
    return None


def _explicit_amount_conflict(text):
    return bool(re.search(r'待核|哪个正确|金额.*不确定', text) and len(set(_amounts(text))) > 1)


def _patch(state,inquiry,fields,sources,event,message):
    if not isinstance(fields,dict) or set(fields)-set(CONTEXT_FIELDS):raise ContextError('UNKNOWN_INQUIRY_FIELDS')
    sources=sources or {}
    changed={}
    fields=dict(fields)
    row_source = _multi_row_source(message, fields, event)
    restated = _restated_tenor(message, inquiry['fields'], fields, event)
    if restated:
        fields['tenor'] = restated
        sources = dict(sources, tenor=[message['message_id']])
    if inquiry['fields'].get('funding_direction') is not None and not re.search(r'借|出|融入|融出|收|正回购|逆回购',message['raw_text']):
        fields.pop('funding_direction',None)
    split=state.get('explicit_split') or state.get('explicit_follow_on') or {}
    if split.get('message_id')==message['message_id'] and fields.get('amount_wan') in _amounts(message['raw_text']) and inquiry.get('inquiry_id')!='quote':
        sources=dict(sources)
        for key in ('funding_direction','tenor','rate_pct'):
            if fields.get(key) is None and inquiry['fields'].get(key) is None and split['fields'].get(key) is not None:
                fields[key]=split['fields'][key];sources[key]=split['field_sources'].get(key,{}).get('message_ids',[])
        if not inquiry.get('counterparty_sender_id'):inquiry['counterparty_sender_id']=split.get('counterparty_sender_id')
    approximate=bool(re.search(NUM+r'\s*(?:kw|k|w|e|亿元|万元|亿|万)\s*(?:多|左右|上下|以上|以下)|(?:大约|大概|约莫)\s*'+NUM,message['raw_text'],re.I))
    if approximate and len(_amounts(message['raw_text']))==1:
        fields.pop('amount_wan',None)
        if re.search(r'改成|改为|金额.*改|量.*改',message['raw_text']) and inquiry['fields'].get('amount_wan') is not None:
            changed['amount_wan']={'old':inquiry['fields']['amount_wan'],'new':None}
            inquiry['fields']['amount_wan']=None;inquiry['field_sources'].pop('amount_wan',None)
    if inquiry.get('inquiry_id')=='quote':
        if fields.get('rate_pct') is not None and fields['rate_pct'] not in _rates(message['raw_text']):fields.pop('rate_pct',None)
    if re.search(r'^\s*\d{2,3}\s*(?:来|给我)',message['raw_text']):
        # A two-digit counteroffer question is not a grounded decimal price.
        fields.pop('rate_pct',None)
        inquiry['price_under_negotiation']=True
    if inquiry.get('price_under_negotiation') and not _rates(message['raw_text']) and not re.search(r'^\s*\d{2}\s*(?:给你|给吧|给|就按)',message['raw_text']) and not event.get('resolve_issues'):
        # A later explanation does not turn an unaccepted shorthand into a price.
        fields.pop('rate_pct',None)
    if _explicit_amount_conflict(message['raw_text']):
        fields={k:v for k,v in fields.items() if k!='amount_wan'}
        if 'CONFLICTING_AMOUNT_REQUIRES_CLARIFICATION' not in inquiry.setdefault('issues', []):
            inquiry['issues'].append('CONFLICTING_AMOUNT_REQUIRES_CLARIFICATION')
            changed['issues'] = list(inquiry['issues'])
    old_amount=inquiry['fields'].get('amount_wan')
    amount_base_complete=_proof_complete(inquiry.get('field_sources',{}).get('amount_wan',{}),state)
    delta=event.get('amount_delta_wan')
    computed_total=None
    if delta is not None:
        if isinstance(delta,bool) or not isinstance(delta,(int,float)) or not math.isfinite(delta) or not old_amount or abs(delta) <= 0:
            raise ContextError('AMOUNT_DELTA_INVALID')
        raw=message['raw_text']
        if delta>0 and not re.search(r'加|增|多发',raw):raise ContextError('INCREASE_WITHOUT_EVIDENCE')
        if delta<0 and not re.search(r'减|少发|少借',raw):raise ContextError('DECREASE_WITHOUT_EVIDENCE')
        amounts=_amounts(raw)
        if not amounts:
            amounts=[float(m) for m in re.findall(r'(?:加|增|多发|减|少发|少借)\s*('+NUM+r')',raw) if float(m) >= 1.0]
        if not any(abs(abs(delta)-a)<1e-8 for a in amounts):raise ContextError('DELTA_NOT_IN_SOURCE')
        computed_total=float(Decimal(str(old_amount))+Decimal(str(delta)));_number(computed_total,'amount_wan')
        if fields.get('amount_wan') is not None and abs(fields['amount_wan']-computed_total)>1e-8:raise ContextError('TOTAL_DELTA_CONFLICT')
        fields=dict(fields,amount_wan=computed_total)
    for key,value in fields.items():
        direction_from_quote=False
        rate_quote=None
        shorthand_basis=None
        if key=='huaxia_repo_direction':continue
        if value is None:continue
        unchanged=inquiry['fields'].get(key)==value
        strengthened=False
        if unchanged and not event.get('resolve_issues'):
            prior=inquiry.get('field_sources',{}).get(key,{})
            # 同一笔上，对侧再次明报相同的量或价，仍然是独立证据。未重报的值不换发言方。
            prior_ids = prior.get('message_ids') or []
            source = (state.get('sources') or {}).get(prior_ids[-1]) if prior_ids else None
            bilateral = (key in ('amount_wan', 'rate_pct') and sources.get(key) == [message['message_id']]
                         and source and source.get('message_direction') in ('sent', 'received')
                         and source['message_direction'] != message['message_direction'])
            if message.get('source_text_complete') is not False and (bilateral or prior.get('kind')!='explicit' or not _proof_complete(prior,state)):
                try:
                    _check_field(key,value,[message],state,inquiry,event)
                    strengthened=key!='rate_pct' or value in _rates(message['raw_text'])
                except ContextError:pass
            if not strengthened:continue
        ids=sources.get(key) or event.get('source_message_ids') or [message['message_id']]
        if strengthened:ids=[message['message_id']]
        if isinstance(ids,list):
            resolved=[]
            for mid in ids:
                quote=next((q for q in state.get('quotes',[]) if q['quote_id']==mid),None) if mid not in state.get('sources',{}) and mid!=message['message_id'] else None
                resolved.extend((quote.get('field_sources',{}).get(key,{}).get('message_ids') or [quote['source_message_id']]) if quote else [mid])
            ids=list(dict.fromkeys(resolved))
        if key=='rate_pct' and event.get('resolve_issues') is True and inquiry.get('issues') and not _rates(message['raw_text']):
            ordinal=state['inquiries'].index(inquiry)+1
            word={1:'一',2:'二',3:'三',4:'四',5:'五',6:'六',7:'七',8:'八',9:'九'}.get(ordinal,str(ordinal))
            explicit=bool(inquiry['fields'].get('our_account_raw') and inquiry['fields']['our_account_raw'] in message['raw_text']) or bool(re.search('第(?:'+str(ordinal)+'|'+word+')笔',message['raw_text']))
            pending=[h for h in inquiry.get('history',[]) if 'issues' in h.get('changed_fields',{})]
            if explicit and pending:
                mid=pending[-1]['message_id'];source=state.get('sources',{}).get(mid,{})
                rates=set(_rates(source.get('raw_text','')))
                if rates=={value} and re.search(r'改|调整|价格|利率',source.get('raw_text','')):
                    ids=list(dict.fromkeys(ids+[mid]))
        shorthand=re.search(r'^\s*(\d{2})\s*(?:给你|给吧|给|就按)',message['raw_text']) if key=='rate_pct' else None
        if shorthand and value not in _rates(message['raw_text']):
            shorthand_basis=_shorthand_basis(state,message, inquiry=inquiry if inquiry.get('price_under_negotiation') else None)
            if shorthand_basis is None:raise ContextError('RATE_SHORTHAND_BASIS_UNRESOLVED')
            value=float(Decimal(shorthand_basis[0])+Decimal(shorthand[1])/100)
            ids=list(dict.fromkeys([message['message_id'],shorthand_basis[1]]))
        if unchanged and message['message_id'] not in ids:continue
        evidence=_source_texts(state,row_source,ids)
        if key=='tenor' and _tenor(value) not in set().union(*(_source_tenors(s['raw_text']) for s in evidence)) and not _source_tenors(message['raw_text']):
            related=state.get('explicit_follow_on') or state.get('explicit_split') or {}
            context_ids=[]
            if related.get('message_id')==message['message_id'] and related['fields'].get('tenor')==_tenor(value):
                context_ids=related['field_sources'].get('tenor',{}).get('message_ids',[])
            else:
                quotes=[q for q in state.get('quotes',[]) if q.get('source_text_complete') is not False and q['fields'].get('tenor') and _instant(q)<=_instant(message) and
                        (message.get('conversation_type')!='group' or q['message_direction']=='sent' or q['sender_id']==message['sender_id'])]
                if quotes and {q['fields']['tenor'] for q in quotes}=={_tenor(value)}:
                    quote=max(quotes,key=_instant)
                    context_ids=quote.get('field_sources',{}).get('tenor',{}).get('message_ids',[])
            if context_ids:
                ids=list(dict.fromkeys(ids+context_ids));evidence=_source_texts(state,message,ids)
        if key=='amount_wan' and computed_total is None:
            candidates=set(_amounts('\n'.join(s['raw_text'] for s in evidence)))
            if len(candidates)==1 and value not in candidates:value=next(iter(candidates))
        grounded_directions={_direction_from_source(s,event.get('direction_subject','sender')) for s in evidence} if key=='funding_direction' else set()
        grounded_directions.discard(None)
        if key=='funding_direction' and len(grounded_directions)==1:value=next(iter(grounded_directions))
        if key=='funding_direction' and not grounded_directions:
            tenor=fields.get('tenor') or inquiry['fields'].get('tenor')
            if tenor:
                tenor=_tenor(tenor)
                candidates=[q for q in state.get('quotes',[]) if q['fields'].get('tenor')==tenor and q['fields'].get('funding_direction') in ('借','出') and q.get('source_text_complete') is not False and
                            _instant(q)<=_instant(message) and (message.get('conversation_type')!='group' or q['message_direction']=='sent' or q['sender_id']==message['sender_id'])]
                directions={q['fields'].get('funding_direction') for q in candidates};directions.discard(None)
                request_evidence=bool(re.search(r'拿|来|给我|要|有合适|接|借|出不|能出|能借|可出|可借|出吗|借吗',message['raw_text'])) or bool(_amounts(message['raw_text']) and re.search(r'隔夜|\d+\s*[dD天日]',message['raw_text']))
                if event.get('event_type')=='quote' and _explicit_quote_reprice(message['raw_text']):
                    candidates=[q for q in candidates if q['sender_id']==message['sender_id'] and q['message_direction']==message['message_direction']]
                    directions={q['fields']['funding_direction'] for q in candidates}
                    request_evidence=True
                if candidates and len(directions)==1 and request_evidence:
                    value=next(iter(directions))
                    quote=max(candidates,key=_instant)
                    proof_ids=quote.get('field_sources',{}).get('funding_direction',{}).get('message_ids') or [quote['source_message_id']]
                    ids=list(dict.fromkeys(ids+proof_ids));evidence=_source_texts(state,message,ids)
                    direction_from_quote=True
        # An unrelated inquiry's source cannot silently rewrite this inquiry.
        quote_sources={q['source_message_id'] for q in state.get('quotes',[])}
        other_bound={mid for other in state.get('inquiries',[]) if other.get('inquiry_id')!=inquiry.get('inquiry_id')
                     for proof in other.get('field_sources',{}).values() for mid in proof.get('message_ids',[])}
        own_bound={mid for proof in inquiry.get('field_sources',{}).values() for mid in proof.get('message_ids',[])}
        if key in INHERITABLE_FIELDS and not direction_from_quote:
            # Carried-over terms (tenor, direction, accounts) may cite the recent same-conversation context
            # that actually states them; the source message id is recorded. New prices/amounts never do.
            try:_check_field(key,value,evidence,state,inquiry,event)
            except ContextError:
                extra=_inherited_source(state,message,key,value,event,other_bound-own_bound-quote_sources,
                                        _tenor(fields.get('tenor') or inquiry['fields'].get('tenor')) if (fields.get('tenor') or inquiry['fields'].get('tenor')) else None)
                if extra:
                    ids=list(dict.fromkeys(ids+[extra]));evidence=_source_texts(state,message,ids)
        split=state.get('explicit_split') or state.get('explicit_follow_on') or {}
        if split.get('message_id')==message['message_id'] and key in ('tenor','funding_direction','rate_pct') and value==split['fields'].get(key):
            own_bound.update(split['field_sources'].get(key,{}).get('message_ids',[]))
        if any(mid in other_bound-own_bound-quote_sources and mid!=message['message_id'] for mid in ids):
            if message['message_id'] not in ids:raise ContextError('CROSS_INQUIRY_SOURCE')
            _check_field(key,value,[message],state,inquiry,event)
        # 历史来源已核对作用域、参与人和询价归属。当句独立点明唯一档位时，只记当句证据。
        if key == 'tenor' and not any(message.get(k) for k in (
                'reply_to_message_id', 'reply_reference', 'target_quote_id', 'reply_snapshot', 'target_ordinal')):
            explicit_terms = _source_tenors(message['raw_text'])
            if (message.get('source_text_complete') is not False and explicit_terms == {_tenor(value)}
                    and all(s.get('source_text_complete') is not False for s in evidence)):
                ids = [message['message_id']]
                evidence = [row_source]
            elif (not explicit_terms and event.get('event_type') == 'open'
                  and split.get('message_id') != message['message_id']):
                # 模型给出的单个分档 ID 此时已还原为原消息。多档原文不能独自证明选择了其中哪一档。
                sources_with_terms = [_source_tenors(s['raw_text']) for s in evidence]
                if (any(s.get('message_id') in quote_sources and len(terms) > 1
                        for s, terms in zip(evidence, sources_with_terms))
                        and {_tenor(value)} not in sources_with_terms
                        and not _spoken_quote_leg(state, message, ids, _tenor(value))):
                    raise ContextError('TARGET_AMBIGUOUS')
        if unchanged and event.get('resolve_issues'):evidence=[message]
        if key=='rate_pct' and not shorthand_basis and value not in _rates(message['raw_text']):
            related_quotes=[q for q in state.get('quotes',[]) if q['fields'].get('rate_pct')==value
                            and set((q.get('field_sources', {}).get(key) or {}).get('message_ids')
                                    or [q['source_message_id']]).intersection(ids)]
            if related_quotes:
                amount=fields.get('amount_wan',inquiry['fields'].get('amount_wan'))
                eligible=[q for q in related_quotes if _quote_amount_eligible(q,amount,message['raw_text'])]
                # 多期限共用一条价格证据，不能因来源时间相同而绑定到第一档。
                tenor = fields.get('tenor') or inquiry['fields'].get('tenor')
                if tenor and len(related_quotes) > 1:
                    period = _tenor(tenor)
                    eligible = [q for q in eligible if q['fields'].get('tenor') == period]
                if not eligible:
                    if 'QUOTE_CONDITIONS_UNMET' not in inquiry.setdefault('issues',[]):inquiry['issues'].append('QUOTE_CONDITIONS_UNMET')
                    continue
                rate_quote=max(eligible,key=_instant)
        value=computed_total if key=='amount_wan' and computed_total is not None else value if direction_from_quote else _check_field(key,value,evidence,state,inquiry,event)
        # 当轮只问期限和金额，方向来自被承接的报价。先核验全部输入，再去掉不含方向的当轮编号。
        if (key == 'funding_direction' and event.get('event_type') == 'open'
                and len(ids) == 2 and message['message_id'] in ids
                and split.get('message_id') != message['message_id']
                and not _direction_from_source(row_source, 'sender')
                and all(s.get('source_text_complete') is not False for s in evidence)):
            prior_id = next((mid for mid in ids if mid != message['message_id']), None)
            tenor = fields.get('tenor') or inquiry['fields'].get('tenor')
            if (prior_id in quote_sources and tenor and _source_tenors(row_source['raw_text']) == {_tenor(tenor)}
                    and any(q.get('source_message_id') == prior_id and q['fields'].get('tenor') == _tenor(tenor)
                            and q['fields'].get('funding_direction') == value
                            and (q.get('field_sources', {}).get(key) or {}).get('message_ids') == [prior_id]
                            for q in state.get('quotes') or [])):
                ids = [prior_id]
        # 拆单沿用主单已核实的方向。先验证模型引用的每项证据，不能用简化来源绕过归属检查。
        if (key == 'funding_direction' and split.get('message_id') == message['message_id']
                and value == split['fields'].get(key) and message['message_id'] not in ids
                and not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id'))):
            parent_ids = split['field_sources'].get(key, {}).get('message_ids') or []
            if (parent_ids and set(parent_ids) <= set(ids)
                    and all(s.get('source_text_complete') is not False and
                            _direction_from_source(s, event.get('direction_subject', 'sender')) == value
                            for s in evidence)):
                ids = list(parent_ids)
        changed[key]={'old':inquiry['fields'].get(key),'new':value}
        if unchanged:changed[key]['evidence_strengthened']=True
        inquiry['fields'][key]=value
        if key=='amount_wan':
            ev_text='\n'.join(s['raw_text'] for s in evidence)
            matched_sum=next((parts for _,_,total,parts in _amount_sums(ev_text) if abs(total-value)<1e-8), None)
            if event.get('amount_parts_wan') and event['amount_parts_wan'] != matched_sum:
                raise ContextError('AMOUNT_PARTS_SOURCE_CONFLICT')
            if matched_sum:
                inquiry['fields']['amount_parts_wan']=list(matched_sum)
            elif not unchanged and 'amount_parts_wan' in inquiry['fields']:
                inquiry['fields']['amount_parts_wan'] = []
        if key=='rate_pct':inquiry['price_under_negotiation']=False
        inquiry['field_sources'][key]={'message_ids':ids,'kind':'explicit_delta' if key=='amount_wan' and computed_total is not None else ('explicit' if ids==[message['message_id']] else 'same_inquiry_context')}
        proof=inquiry['field_sources'][key]
        proof['evidence_complete']=all(s.get('source_text_complete') is not False for s in evidence)
        if key=='amount_wan' and computed_total is not None and value not in _amounts(message['raw_text']):
            proof['evidence_complete']=proof['evidence_complete'] and amount_base_complete
            proof['base_inquiry_version']=inquiry.get('version')
        if shorthand_basis:proof.update(kind='contextual_rate_shorthand',base_message_id=shorthand_basis[1])
        if rate_quote:
            inquiry.update(source_quote_id=rate_quote['quote_id'], source_quote_version=rate_quote.get('version', 1))
            inquiry['field_sources'][key].update(kind='matched_quote',quote_id=rate_quote['quote_id'],
                                                 quote_version=rate_quote.get('version', 1))
        if key=='rate_pct' and value in _rates(message['raw_text']):inquiry['issues']=[x for x in inquiry.get('issues',[]) if x!='QUOTE_CONDITIONS_UNMET']
    clear=event.get('clear_fields') or []
    if not isinstance(clear,list) or any(k not in CONTEXT_FIELDS for k in clear):raise ContextError('CLEAR_FIELDS_INVALID')
    if clear and not CLEAR_INSTRUCTION.search(message['raw_text']):raise ContextError('CLEAR_WITHOUT_EVIDENCE')
    for key in clear:
        changed[key]={'old':inquiry['fields'].get(key),'new':None};inquiry['fields'][key]=None
        inquiry['field_sources'].pop(key,None)
    direction=inquiry['fields'].get('funding_direction')
    inquiry['fields']['huaxia_repo_direction']='正回购' if direction=='借' else '逆回购' if direction=='出' else None
    return changed


def _p5_fill_tenor_siblings(state,message):
    """M2/P5 (fast rules): "7天14天 1.6 出5亿" gives one quote per tenor; the single price/amount apply to every tenor."""
    raw=message['raw_text']
    try:tenors=_source_tenors(raw)
    except ContextError:return
    if len(tenors)<2 or len(set(_rates(raw)))!=1 or len(_amounts(raw))>1:return
    mine=[q for q in state['quotes'] if q.get('source_message_id')==message['message_id'] and not q.get('superseded_by_quote_id')]
    priced=[q for q in mine if q['fields'].get('rate_pct') is not None and q['fields'].get('funding_direction')]
    if len(priced)>1 and len(priced)<len(mine):
        # 仅单行前置共用利率可排除已从首档承价的分档，金额、门槛及独立行仍逐档核对。
        shared = globals().get('_FB_SHARED_RATE')
        if shared is None:
            from huaxia.funding_blocks import _FB_SHARED_RATE as shared
        strip = globals().get('cg_strip_broker')
        if strip is None:
            from huaxia.context_guards import cg_strip_broker as strip
        if shared.fullmatch(strip(raw).strip()):
            priced=[q for q in priced if not q.get('split_from_quote_id')]
    if len(priced)!=1:return
    base=priced[0]
    for q in mine:
        f=q['fields']
        if q is base or f.get('rate_pct') is not None or f.get('tenor') not in tenors or f.get('funding_direction') not in (None,base['fields']['funding_direction']):continue
        for key in ('funding_direction','huaxia_repo_direction','rate_pct','amount_wan'):
            if f.get(key) is None and base['fields'].get(key) is not None:
                f[key]=copy.deepcopy(base['fields'][key])
                if key in base.get('field_sources',{}):q.setdefault('field_sources',{})[key]=copy.deepcopy(base['field_sources'][key])
        q['split_from_quote_id']=base['quote_id']


def _state_output(state,changes,message,status='ok'):
    current=copy.deepcopy(state['inquiries'])
    blocked=state.get('blocked_inquiries',{})
    for inquiry in current:
        if inquiry['inquiry_id'] in blocked and inquiry['status']!='cancelled':
            inquiry['status']='needs_clarification'
            inquiry['issues']=list(dict.fromkeys(inquiry.get('issues',[])+['UNAPPLIED_MESSAGE_REQUIRES_REVIEW']))
    final=[copy.deepcopy(i) for i in current if i['status']=='confirmed']
    quotes=[copy.deepcopy(q) for q in state['quotes'] if q['source_message_id']==message['message_id']]
    return {'schema_version':'context-1.0','processing_status':status,'message_id':message['message_id'],
            'conversation_id':state['conversation_id'],'version':state['version'],
            'current_results':current,'final_results':final,'quote_results':quotes,
            'collateral_results':copy.deepcopy(state.get('collateral_records',[])),
            'changes':changes,'issues':copy.deepcopy(state.get('issues',[])), 'state':state,
            'source_text_complete':message.get('source_text_complete',True)}


def _structured_quote_events(message,state, *, independent_only=False):
    handler=globals().get('structured_quote_events')
    if handler is None:
        from huaxia.quote_conditions import structured_quote_events as handler
    return handler(message,globals(),state,independent_only=independent_only)


def _split_conflict(original, message):
    out = _state_output(original, [], message, 'needs_clarification')
    out['issues'].append({'message_id':message['message_id'], 'code':'SPLIT_PAYMENT_CONFLICT'})
    return out


def _split_conserved(state, message, amounts):
    # 即使模型已给 update，也须检查最终写入的逐户分量，不能在原总量之外再加一笔。
    split = state['explicit_split']
    rows = [i for i in state['inquiries'] if i.get('status') != 'cancelled']
    if len(rows) != len(amounts) or not all(i['fields'].get('amount_wan') for i in rows):
        return False
    if sorted(i['fields']['amount_wan'] for i in rows) != sorted(amounts):
        return False
    names = set()
    for item in rows:
        fields = item['fields']
        if item.get('field_sources', {}).get('amount_wan', {}).get('message_ids') != [message['message_id']]:
            return False
        for slot in ('our_account_raw', 'counterparty_account_raw'):
            name = fields.get(slot)
            if not name:
                continue
            if (item['inquiry_id'] == split['parent_id'] and split['fields'].get(slot)
                    and name != split['fields'][slot]):
                return False
            matches = [line for line in message['raw_text'].splitlines() if name in line]
            if len(matches) != 1 or _amounts(matches[0]) != [fields['amount_wan']] or (slot, name) in names:
                return False
            names.add((slot, name))
    return True


def apply_events(message,state,events):
    message=validate_message(copy.deepcopy(message));state=load_state(state,message)
    if _money_private_conflict(message, state, message.get('reply_to_message_id')):
        out = _state_output(state, [], message, 'needs_clarification')
        out['issues'].append({'message_id': message['message_id'], 'code': 'REFERENCE_PARTICIPANT_MISMATCH'})
        out['message_analysis'] = {'intent': 'OTHER', 'observation_only': True, 'target_quote_id': None,
                                   'target_resolution': 'REFERENCE_PARTICIPANT_MISMATCH'}
        return out
    existing=state.get('sources',{}).get(message['message_id'])
    tracked=(message['message_id'] in state.get('seen_message_ids',[]) or message['message_id'] in state.get('message_quote_links',{})
             or message['message_id'] in state.get('collateral_seen_ids',[])
             or any(q.get('source_message_id')==message['message_id'] for q in state['quotes']))
    if existing and tracked:
        old_raw=existing.get('source_raw_text') if existing.get('source_raw_text') is not None else existing.get('raw_text')
        new_raw=message.get('source_raw_text') if message.get('source_raw_text') is not None else message.get('raw_text')
        digest=existing.get('_raw_text_sha256')
        if digest:
            raw_same=(hashlib.sha256(str(new_raw or '').encode('utf-8')).hexdigest()==digest)
        else:
            raw_same=(old_raw==new_raw)
        signature = (hashlib.sha256(json.dumps(message['reply_snapshot'], ensure_ascii=False, sort_keys=True).encode()).hexdigest()
                     if message.get('reply_snapshot') else None)
        if (not raw_same or signature != existing.get('snapshot_digest') or any(existing.get(k)!=message.get(k) for k in (
                'sender_id','message_direction','message_time','reply_to_message_id','reply_reference','target_quote_id',
                'target_ordinal','target_record_id','collateral_record_id','list_revision','historical_reference_id',
                'reference_conversation_id','reference_source_account_id'))):
            out=_state_output(state,[],message,'needs_clarification')
            out['issues'].append({'message_id':message['message_id'],'code':'MESSAGE_ID_CONTENT_CONFLICT'})
            return out
        return _state_output(state,[],message,'duplicate')
    if message['message_id'] in state.get('seen_message_ids',[]):return _state_output(state,[],message,'duplicate')
    if state.get('last_message_time') and _instant(message)<_instant({'message_time':state['last_message_time']}):
        collateral = bool(events and all(isinstance(ev, dict) and ev.get('event_type') == 'collateral' for ev in events))
        if not collateral:
            state.setdefault('blocked_inquiries',{}).update({i['inquiry_id']:message['message_id'] for i in state['inquiries'] if i['status']!='cancelled'})
        out=_state_output(state,[],message,'needs_clarification')
        if collateral:
            out['message_analysis'] = {'intent':'OTHER', 'collateral_only':True,
                                       'target_resolution':'LATE_MESSAGE_REPLAY_REQUIRED'}
        else:
            out['final_results']=[]
        out['issues']=out['issues']+[{'message_id':message['message_id'],'code':'LATE_MESSAGE_REPLAY_REQUIRED'}]
        return out
    if not isinstance(events,list) or len(events)>40:raise ContextError('EVENTS_INVALID')
    original=copy.deepcopy(state);_record_source(state,message);changes=[]
    events=copy.deepcopy(events)
    for event in events:
        if not isinstance(event,dict):continue
        values=event.get('fields',{})
        if not isinstance(values,dict):continue
        if event.get('event_type')=='open' and not set(values)-set(CONTEXT_FIELDS):
            raw=message['raw_text']
            present_entity=any(isinstance(v,str) and v and v not in ('我','我们','你','本方','对方','整量','散量') and v in raw for k,v in values.items() if k.endswith('_raw'))
            current_fact=bool(_amounts(raw) or _source_tenors(raw) or _rates(raw) or present_entity)
            requests_trade=bool(re.search(r'借|出|收|融入|融出|融资|正回购|逆回购|询价|新单|来|拿|要|给我|接',raw))
            if not current_fact and not requests_trade:
                event.clear()
                event.update({'event_type':'question','question_field':'rate_pct'} if re.search(r'便宜|优惠|降|利率|价格|价',raw) else {'event_type':'noop'})
                continue
        accounts=[values.get(k) for k in ('our_account_raw','counterparty_account_raw') if values.get(k)]
        if event.get('event_type')=='open' and accounts and all(_collateral_label(v) for v in accounts) and re.search(r'借|出',message['raw_text']) and not re.search(r'账户|产品户|\d+号|计划|专户',message['raw_text']):
            event['event_type']='quote'
            event['fields']={k:v for k,v in values.items() if k not in ('our_account_raw','counterparty_account_raw','our_trader_raw','counterparty_trader_raw')}
    active=[i for i in state['inquiries'] if i['status']!='cancelled']
    # 模型可以先列出待核原因再列新单。仅当原文已证实金额冲突、且没有其他目标，
    # 才先建立唯一询价。历史目标和其他原因仍须按原事件逐一核对。
    if (not active and len(events) > 1 and _explicit_amount_conflict(message['raw_text'])
            and all(isinstance(ev, dict) and (ev.get('event_type') == 'open' or (
                ev.get('event_type') == 'ambiguous' and not ev.get('target_id')
                and ev.get('reason') == 'CONFLICTING_AMOUNT_REQUIRES_CLARIFICATION')) for ev in events)
            and sum(ev['event_type'] == 'open' for ev in events) == 1):
        events.sort(key=lambda ev: ev['event_type'] != 'open')
    strip_broker = globals().get('cg_strip_broker')
    if strip_broker is None:
        from huaxia.context_guards import cg_strip_broker as strip_broker
    follow_raw = strip_broker(message['raw_text'])
    follow_on=re.fullmatch(r'\s*(?:再来|再要|另来)\s*'+NUM+r'\s*(?:kw|k|w|e|亿元|万元|亿|万)\s*(?:可以不|可以吗|行吗|吧)?[?？!！。~～]?\s*',follow_raw,re.I)
    if follow_on and len(active)==1 and len(_amounts(follow_raw))==1 and (message.get('conversation_type')!='group' or active[0].get('counterparty_sender_id')==message['sender_id']):
        parent=active[0]
        state['explicit_follow_on']={'message_id':message['message_id'],'parent_id':parent['inquiry_id'],'fields':copy.deepcopy(parent['fields']),'field_sources':copy.deepcopy(parent['field_sources']),'counterparty_sender_id':parent.get('counterparty_sender_id')}
        # The entire message is one new amount request, so no extra model event
        # may also mutate the original inquiry or open a duplicate.
        events=[{'event_type':'open','fields':{}}]
        for event in events:
            if isinstance(event,dict) and event.get('event_type') in ('open','update'):
                event['event_type']='open';event.pop('target_id',None)
                event['fields']={k:v for k,v in event.get('fields',{}).items() if k not in ('our_account_raw','counterparty_account_raw','our_trader_raw','counterparty_trader_raw')}
                event['fields']['amount_wan']=_amounts(follow_raw)[0]
                event.setdefault('field_sources',{})['amount_wan']=[message['message_id']]
                for key in ('funding_direction','tenor','rate_pct'):
                    if parent['fields'].get(key) is not None:
                        event['fields'][key]=parent['fields'][key]
                        event['field_sources'][key]=parent['field_sources'].get(key,{}).get('message_ids',[])
                break
    split_text=re.sub(r'(?:合计|总计|总量)\s*'+NUM+r'\s*(?:kw|k|w|e|亿元|万元|亿|万)', '', message['raw_text'],flags=re.I)
    split_amounts=_amounts(split_text)
    split_parent = None
    if (active and '\n' in message['raw_text']
            and any(isinstance(x, dict) and x.get('event_type') in ('open', 'update') for x in events)):
        plan = globals().get('fb_split_plan')
        if plan is None:
            from huaxia.funding_blocks import fb_split_plan as plan
        count, split = plan(message, state, globals(), active, updates_parent=any(
            isinstance(ev, dict) and ev.get('event_type') == 'update' for ev in events))
        if split == []:
            return _split_conflict(original, message)
        if split:
            events = split
        if count and (len(split_amounts) >= 2 or len(events) > 1 and any(
                isinstance(ev, dict) and ev.get('event_type') == 'open' for ev in events)):
            parent = active[0]
            total = sum(Decimal(str(n)) for n in split_amounts)
            if (count != len(split_amounts) or not parent['fields'].get('amount_wan')
                    or total != Decimal(str(parent['fields']['amount_wan']))
                    or any(not isinstance(ev, dict) or ev.get('event_type') not in ('open', 'update')
                           or ev.get('target_id') not in (None, parent['inquiry_id']) for ev in events)):
                return _split_conflict(original, message)
            split_parent = parent['inquiry_id']
            state['explicit_split'] = {'message_id':message['message_id'], 'parent_id':split_parent,
                'fields':copy.deepcopy(parent['fields']), 'field_sources':copy.deepcopy(parent['field_sources']),
                'counterparty_sender_id':parent.get('counterparty_sender_id')}
            if not any(ev.get('event_type') == 'update' for ev in events):
                for event in events:
                    if event.get('event_type') == 'open' and isinstance(event.get('fields'), dict) and event['fields'].get('amount_wan') in split_amounts:
                        event.update(event_type='update', target_id=split_parent)
                        break
    try:
        canonical_quotes=_structured_quote_events(message,state) if any(isinstance(e,dict) and 'structured_quote_index' in e for e in events) else None
        offer_lines = []
        if len(events)>1 and all(isinstance(x, dict) and x.get('event_type')=='quote' for x in events):
            offer_lines=[s for s in funding_lines(message['raw_text']) if _source_tenors(s) and _rates(s)]
            if len(offer_lines) != len(events):
                # 同行多档只有期限与价格逐项对应时才可就近读取起量。公共门槛仍按原规则处理。
                split = [part.strip() for line in offer_lines
                         for part in re.split(r'(?=隔夜|O/N|(?<![A-Z])ON(?![A-Z])|(?<![\d.])[1-9]\d*\s*(?:个月|[DM天日月]))', line, flags=re.I)
                         if _source_tenors(part) and _rates(part)]
                if (len(split) == len(events) and all(_quote_limits(s)['min_ticket_wan'] is not None
                        and _source_tenors(s) == {x.get('fields', {}).get('tenor')}
                        and _rates(s) == [x.get('fields', {}).get('rate_pct')] for x, s in zip(events, split))):
                    offer_lines = split
        if canonical_quotes is not None and events!=canonical_quotes:raise ContextError('QUOTE_DETAILS_NOT_GROUNDED')
        for idx,event in enumerate(events):
            if not isinstance(event,dict):raise ContextError('EVENT_OBJECT_REQUIRED')
            kind=event.get('event_type')
            if kind=='open' and not state['inquiries'] and not state['quotes']:
                fields=event.get('fields',{})
                if isinstance(fields,dict) and len(fields)==1 and next(iter(fields)) in ('our_account_raw','counterparty_account_raw') and next(iter(fields.values()))==message['raw_text'].strip():
                    # An isolated, unlabelled account name provides no inquiry or role.
                    continue
            if kind in ('noop','ack','collateral'):
                if kind=='collateral':
                    state['last_topic']='collateral';state['pending_question']=None
                continue
            if kind=='question':
                field=event.get('question_field')
                if field not in CONTEXT_FIELDS+('acceptance','collateral','unknown'):raise ContextError('QUESTION_FIELD_INVALID')
                target=event.get('target_id') or state.get('focus_id')
                if target:_inquiry(state,target)
                state['pending_question']={'question_field':field,'target_id':target,'message_id':message['message_id'],'asked_by':message['message_direction']}
                continue
            if kind=='quote':
                if 'structured_quote_index' in event:
                    index=event['structured_quote_index']
                    if isinstance(index,bool) or not isinstance(index,int):raise ContextError('QUOTE_INDEX_INVALID')
                    candidates=canonical_quotes
                    if not candidates or not 0<=index<len(candidates) or event!=candidates[index]:raise ContextError('QUOTE_DETAILS_NOT_GROUNDED')
                    canonical=candidates[index];details=canonical['quote_details'];base=next((q for q in state['quotes'] if q['quote_id']==canonical.get('base_quote_id')),None)
                    fields={k:None for k in CONTEXT_FIELDS};fields.update(copy.deepcopy(canonical['fields']))
                    for key in ('amount_wan','rate_pct'):
                        if fields.get(key) is not None:_number(fields[key],key)
                    if fields.get('tenor') is not None:fields['tenor']=_tenor(fields['tenor'])
                    direction=fields.get('funding_direction')
                    fields['huaxia_repo_direction']='正回购' if direction=='借' else '逆回购' if direction=='出' else None
                    fields.update(copy.deepcopy(details))
                    try:json.dumps(fields,allow_nan=False)
                    except (ValueError,OverflowError):raise ContextError('QUOTE_NUMBER_OUT_OF_RANGE')
                    complete=message.get('source_text_complete') is not False and (not base or base.get('source_text_complete') is not False)
                    proofs={k:{'message_ids':[message['message_id']],'kind':'explicit','evidence_complete':complete} for k,v in fields.items() if v is not None}
                    if base:
                        for key,proof in base.get('field_sources',{}).items():
                            if key in CONTEXT_FIELDS:proofs[key]=copy.deepcopy(proof)
                    if fields['pricing_conditions']:
                        refs=list(dict.fromkeys(mid for condition in fields['pricing_conditions']
                            for key in ('condition_source_message_ids','base_source_message_ids') for mid in condition.get(key,[])))
                        proofs['pricing_conditions']={'message_ids':refs,'kind':'same_inquiry_context','evidence_complete':complete}
                    missing_basis=any(c.get('basis_status')=='missing' for c in fields['pricing_conditions'])
                    state['quotes'].append({'quote_id':_id('q-',message,idx),'source_message_id':message['message_id'],
                        'message_time':message['message_time'],'message_direction':message['message_direction'],'sender_id':message['sender_id'],
                        'source_text_complete':complete,'fields':fields,'field_sources':proofs,
                        'min_ticket_wan':details.get('min_ticket_wan'),
                        'unresolved_quote_conditions':missing_basis or bool(base and base.get('unresolved_quote_conditions')),
                        'condition_evaluation_required':bool(fields['pricing_conditions']),
                        'condition_schema_version':'quote-conditions-1.0',
                        'extraction_status':'needs_review' if not complete or missing_basis else 'parsed'})
                    if canonical.get('independent_offer'):
                        state['quotes'][-1].update(independent_offer=True, publication=True)
                    if base:
                        base['superseded_by_quote_id']=state['quotes'][-1]['quote_id']
                        state['quotes'][-1]['replaces_quote_id']=base['quote_id']
                    changes.append({'event_type':'quote','quote_id':state['quotes'][-1]['quote_id']})
                    _p5_fill_tenor_siblings(state,message)
                    continue
                holder={'inquiry_id':'quote','fields':{k:None for k in CONTEXT_FIELDS},'field_sources':{}}
                ev_fields=event.get('fields') if isinstance(event.get('fields'),dict) else {}
                if ev_fields.get('tenor') and ev_fields.get('rate_pct') is None and not ev_fields.get('funding_direction'):
                    # 裸期限事件：本条消息前一档已按共享价量克隆出同期限行情时就是同一档，不再重复建单。
                    try:bare_tenor=_tenor(ev_fields['tenor'])
                    except (ContextError,TypeError,AttributeError):bare_tenor=None
                    clone=next((q for q in state['quotes'] if bare_tenor and q.get('source_message_id')==message['message_id']
                                and q.get('split_from_quote_id') and q['fields'].get('tenor')==bare_tenor),None)
                    if clone is not None:
                        continue
                limit_source=message['raw_text']
                limits=_quote_limits(limit_source)
                # 多档同报时，门槛属于原行。跨档公共说明仍由结构化条件分支判定。
                if offer_lines and len(offer_lines)==len(events):
                    line=offer_lines[idx]
                    if (event.get('fields',{}).get('tenor') in _source_tenors(line)
                            and event['fields'].get('rate_pct') in _rates(line)):
                        limit_source=line
                        limits=_quote_limits(line)
                condition_meta={}
                condition_parent=None
                quote_fields=dict(event.get('fields',{}))
                if limits['min_ticket_wan'] is not None and quote_fields.get('amount_wan') == limits['min_ticket_wan']:
                    strip_lim = globals().get('qc_strip_ticket_limits')
                    if strip_lim is None and not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
                        from huaxia.quote_conditions import qc_strip_ticket_limits as strip_lim
                    if not _amounts(strip_lim(limit_source) if callable(strip_lim) else limit_source):
                        quote_fields.pop('amount_wan', None)
                _patch(state,holder,quote_fields,event.get('field_sources'),event,message)
                if limits['min_ticket_wan'] is not None and not holder['fields'].get('ticket_condition'):
                    mk_cond = globals().get('qc_ticket_condition')
                    if mk_cond is None:
                        from huaxia.quote_conditions import qc_ticket_condition as mk_cond
                    t_cond, t_label = mk_cond(limits['min_ticket_wan'], 'gte')
                    holder['fields']['min_ticket_wan'] = limits['min_ticket_wan']
                    holder['fields']['ticket_condition'] = t_cond
                    holder['fields']['ticket_label'] = t_label
                if _explicit_quote_reprice(message['raw_text']):
                    parents=[q for q in state['quotes'] if q.get('status') not in ('cancelled','withdrawn') and not q.get('superseded_by_quote_id') and q['sender_id']==message['sender_id'] and q['message_direction']==message['message_direction'] and
                             q['fields'].get('tenor')==holder['fields'].get('tenor') and q['fields'].get('funding_direction')==holder['fields'].get('funding_direction')]
                    if parents:
                        # Stable arrival order resolves equal source timestamps.
                        prior=max(reversed(parents),key=_instant)
                        limits={k:prior.get(k) for k in ('min_ticket_wan','unresolved_quote_conditions')}
                        if prior.get('source_text_complete') is False:
                            limits['unresolved_quote_conditions']=True
                        if prior.get('condition_schema_version'):
                            condition_parent=prior
                            updater=globals().get('qc_reprice_details')
                            if updater is None:
                                from huaxia.quote_conditions import qc_reprice_details as updater
                            details=updater(prior,holder['fields'].get('rate_pct'),message)
                            holder['fields'].update(details)
                            for key,proof in prior.get('field_sources',{}).items():
                                if key not in CONTEXT_FIELDS:holder['field_sources'][key]=copy.deepcopy(proof)
                            condition_meta={'condition_schema_version':prior['condition_schema_version'],
                                'condition_evaluation_required':bool(details['pricing_conditions']),
                                'source_text_complete':message.get('source_text_complete') is not False and prior.get('source_text_complete') is not False,
                                'extraction_status':'needs_review' if prior.get('source_text_complete') is False or message.get('source_text_complete') is False else 'parsed'}
                            if prior.get('independent_offer'):condition_meta['independent_offer']=True
                        else:
                            for k in ('min_ticket_wan','max_ticket_exclusive_wan','ticket_condition','ticket_label'):
                                if prior['fields'].get(k) is not None and holder['fields'].get(k) is None:holder['fields'][k]=copy.deepcopy(prior['fields'][k])
                state['quotes'].append({'quote_id':_id('q-',message,idx),'source_message_id':message['message_id'],
                    'message_time':message['message_time'],'message_direction':message['message_direction'],'sender_id':message['sender_id'],
                    'source_text_complete':message.get('source_text_complete',True),
                    'fields':holder['fields'],'field_sources':holder['field_sources'],**limits,**condition_meta})
                if condition_parent:
                    condition_parent['superseded_by_quote_id']=state['quotes'][-1]['quote_id']
                    state['quotes'][-1]['replaces_quote_id']=condition_parent['quote_id']
                # M2/P5: one broadcast offering several tenors at one price ("1.6% 出隔夜、出4D") is one quote per tenor.
                base_quote=state['quotes'][-1];raw_text=message['raw_text']
                try:text_tenors=_source_tenors(raw_text)
                except ContextError:text_tenors=set()
                if (not condition_parent and len(text_tenors)>=2 and base_quote['fields'].get('tenor') in text_tenors and
                        base_quote['fields'].get('rate_pct') is not None and base_quote['fields'].get('funding_direction') and
                        len(set(_rates(raw_text)))==1 and len(_amounts(raw_text))<=1):
                    upcoming_quote_tenors=set()
                    for ev in events[idx+1:]:
                        # 只有带价或带方向的后续行情才会自行建单；裸期限事件由本档克隆并共享价量。期限先归一（“14天”==“14D”）。
                        ev_fields=ev.get('fields') if isinstance(ev,dict) and ev.get('event_type')=='quote' else None
                        if not isinstance(ev_fields,dict) or not ev_fields.get('tenor'):continue
                        if ev_fields.get('rate_pct') is None and not ev_fields.get('funding_direction'):continue
                        try:upcoming_quote_tenors.add(_tenor(ev_fields['tenor']))
                        except (ContextError,TypeError,AttributeError):continue
                    for extra_tenor in sorted(text_tenors-{base_quote['fields']['tenor']}):
                        if extra_tenor in upcoming_quote_tenors:
                            continue
                        sibling=next((q for q in state['quotes'] if q['source_message_id']==message['message_id'] and q['fields'].get('tenor')==extra_tenor),None)
                        if sibling is not None:
                            # Fast rules already opened a bare-tenor quote (\"7天14天 1.6 出5亿\"): the shared price/amount apply to it too.
                            sf=sibling['fields']
                            if sf.get('rate_pct') is None and sf.get('funding_direction') in (None,base_quote['fields']['funding_direction']):
                                for key in ('funding_direction','rate_pct','amount_wan','huaxia_repo_direction'):
                                    if sf.get(key) is None and base_quote['fields'].get(key) is not None:
                                        sf[key]=copy.deepcopy(base_quote['fields'][key])
                                        if key in base_quote['field_sources']:sibling['field_sources'][key]=copy.deepcopy(base_quote['field_sources'][key])
                                sibling['split_from_quote_id']=base_quote['quote_id']
                            continue
                        clone=copy.deepcopy(base_quote);clone['quote_id']=base_quote['quote_id']+'-'+extra_tenor
                        clone['fields']['tenor']=extra_tenor;clone['split_from_quote_id']=base_quote['quote_id']
                        clone['field_sources']['tenor']={'message_ids':[message['message_id']],'kind':'explicit','evidence_complete':message.get('source_text_complete') is not False}
                        state['quotes'].append(clone);changes.append({'event_type':'quote','quote_id':clone['quote_id']})
                # 40 档是单条报价的输入限制，不是整场会话的活跃档位上限。
                changes.append({'event_type':'quote','quote_id':base_quote['quote_id']})
                continue
            if kind=='open':
                target=_id('i-',message,idx)
                if any(i['inquiry_id']==target for i in state['inquiries']):continue
                inquiry={'inquiry_id':target,'version':0,'fields':{k:None for k in CONTEXT_FIELDS},'field_sources':{},
                         'status':'draft','issues':[],'missing_fields':list(CORE_FIELDS),'created_message_id':message['message_id'],
                         'history':[],'counterparty_sender_id':message['sender_id'] if message['message_direction']=='received' else None}
                inquiry['price_under_negotiation']=bool(re.search(r'^\s*\d{2,3}\s*(?:来|给我)',message['raw_text']))
                state['inquiries'].append(inquiry)
            elif kind in ('update','cancel','ambiguous'):
                target=event.get('target_id')
                if not target:
                    candidates=[i for i in state['inquiries'] if i['status']!='cancelled']
                    if len(candidates)==1:target=candidates[0]['inquiry_id']
                if not target:raise ContextError('EXPLICIT_TARGET_ID_REQUIRED')
                inquiry=_inquiry(state,target)
                if message.get('conversation_type')=='group' and message['message_direction']=='received' and not inquiry.get('counterparty_sender_id'):
                    raise ContextError('GROUP_COUNTERPARTY_NOT_BOUND')
                if message['message_direction']=='received' and inquiry.get('counterparty_sender_id') not in (None,message['sender_id']):
                    raise ContextError('OTHER_PARTICIPANT_CANNOT_MUTATE_INQUIRY')
            else:raise ContextError('EVENT_TYPE_INVALID')
            if inquiry['status']=='cancelled' and kind=='update':raise ContextError('CANCELLED_INQUIRY_REQUIRES_NEW_OPEN')
            before=copy.deepcopy(inquiry)
            if kind=='cancel':
                if not re.search(r'不借|不出|不要|不加|取消|撤销|撤单|撤了|(?<!不)撤|不做|作废|不用了|算了|撤回|withdraw',message['raw_text'],re.I):raise ContextError('CANCEL_WITHOUT_EVIDENCE')
                inquiry['status']='cancelled';changed={'status':{'old':before['status'],'new':'cancelled'}}
            elif kind=='ambiguous':
                reason = event.get('reason') or 'REFERENCE_AMBIGUOUS'
                existing = inquiry.get('issues', []) if inquiry.get('updated_message_id') == message['message_id'] else []
                if reason in existing:
                    # 本轮已有的同一原因不再升版。明确的新原因单独记录，前一个原因保留在原修订历史。
                    continue
                inquiry['issues']=[reason];changed={'issues':inquiry['issues']}
            else:
                raw=message['raw_text'];ordinal=state['inquiries'].index(inquiry)+1
                ordinal_word={1:'一',2:'二',3:'三',4:'四',5:'五',6:'六',7:'七',8:'八',9:'九'}.get(ordinal,str(ordinal))
                explicit_ref=bool(inquiry['fields'].get('our_account_raw') and inquiry['fields']['our_account_raw'] in raw) or bool(re.search('第(?:'+str(ordinal)+'|'+ordinal_word+')笔',raw))
                keep_resolution=event.get('resolve_issues') is True and explicit_ref and bool(re.search(r'保持|不变|原价|沿用',raw))
                if event.get('resolve_issues') is True and not event.get('fields') and not keep_resolution:
                    raise ContextError('RESOLUTION_FIELDS_REQUIRED')
                patch_fields=event.get('fields',{})
                if keep_resolution:patch_fields={k:v for k,v in patch_fields.items() if before['fields'].get(k)!=v}
                changed=_patch(state,inquiry,patch_fields,event.get('field_sources'),event,message)
                if kind=='open' and not inquiry['fields'].get('settlement_speed'):
                    open_src = _multi_row_source(message, patch_fields, event)
                    src_raw = open_src.get('raw_text', '')
                    if not any(not SETTLEMENT_TERM.fullmatch(sm[0]) for sm in SETTLEMENT_SPAN.finditer(src_raw)):
                        settle_triple = extract_settlement_triple(src_raw, message)
                        if settle_triple:
                            for sk, sv in settle_triple.items():
                                inquiry['fields'][sk] = sv
                                inquiry['field_sources'][sk] = {
                                    'message_ids': [message['message_id']], 'kind': 'explicit',
                                    'evidence_complete': message.get('source_text_complete') is not False,
                                }
                                changed[sk] = {'old': None, 'new': sv}
                if keep_resolution and not changed:changed={'issues':{'old':before.get('issues',[]),'new':[],'source_message_id':message['message_id']}}
                # A tenor/direction change invalidates a price inherited for the old terms.
                if any(k in changed for k in ('tenor','funding_direction')) and before['field_sources'].get('rate_pct',{}).get('kind')=='matched_quote' and 'rate_pct' not in changed:
                    old_price=inquiry['fields']['rate_pct'];inquiry['fields']['rate_pct']=None;inquiry['field_sources'].pop('rate_pct',None)
                    changed['rate_pct']={'old':old_price,'new':None}
                price_proof=inquiry['field_sources'].get('rate_pct',{})
                source_qid = price_proof.get('quote_id') or inquiry.get('source_quote_id')
                source_quote = (next((q for q in state['quotes'] if q['quote_id'] == source_qid), None)
                                if source_qid else None)
                pledge_changed = _update_quote_pledge(inquiry, source_quote, message)
                if pledge_changed:
                    for key in ('collateral_types', 'rating_requirement_raw'):
                        if before['fields'].get(key) != inquiry['fields'].get(key):
                            changed[key] = {'old': before['fields'].get(key), 'new': inquiry['fields'].get(key)}
                if price_proof.get('kind')=='matched_quote':
                    quote=source_quote
                    # 撤销行情只阻止新的承接。已选中的在谈条款仅在改量、改期限或押品时重验。
                    carry = (quote and quote.get('status') in ('cancelled', 'withdrawn')
                             and before['field_sources'].get('rate_pct', {}).get('quote_id') == source_qid
                             and not pledge_changed and not {'amount_wan', 'tenor', 'funding_direction'}.intersection(changed))
                    quote_ok=bool(quote and (carry or _quote_price_eligible(quote,inquiry,state,message)))
                    if quote and (quote.get('source_text_complete') is False or any(not _proof_complete(quote['field_sources'].get(k,{}),state) for k in ('funding_direction','tenor','rate_pct'))) and 'SOURCE_TEXT_PARTIAL' not in inquiry['issues']:
                        inquiry['issues'].append('SOURCE_TEXT_PARTIAL')
                    if quote_ok and message.get('conversation_type')=='group' and not inquiry.get('counterparty_sender_id'):
                        peers={q['sender_id'] for q in state['quotes'] if q['message_direction']=='received' and _quote_price_eligible(q,inquiry,state)}
                        if len(peers)>1:
                            quote_ok=False;inquiry['issues'].append('AMBIGUOUS_GROUP_COUNTERPARTY')
                    if quote and not quote_ok:
                        changed['rate_pct']={'old':inquiry['fields']['rate_pct'],'new':None};inquiry['fields']['rate_pct']=None;inquiry['field_sources'].pop('rate_pct',None)
                    elif quote and quote['message_direction']=='received' and not inquiry.get('counterparty_sender_id'):
                        inquiry['counterparty_sender_id']=quote['sender_id']
                if event.get('resolve_issues') is True:
                    if not changed:raise ContextError('RESOLUTION_NEEDS_NEW_EVIDENCE')
                    inquiry['issues']=[]
                    state.setdefault('blocked_inquiries',{}).pop(target,None)
                old_rate=inquiry['fields'].get('rate_pct');_quote_inheritance(state,inquiry,message)
                _mark_quote_validity(inquiry, before)
                if old_rate!=inquiry['fields'].get('rate_pct'):changed['rate_pct']={'old':old_rate,'new':inquiry['fields']['rate_pct']}
            if message.get('source_text_complete') is False or any(p.get('evidence_complete') is False for p in inquiry['field_sources'].values()) or any(
                state['sources'].get(mid,{}).get('source_text_complete') is False
                for proof in inquiry['field_sources'].values() for mid in proof.get('message_ids',[])):
                if 'SOURCE_TEXT_PARTIAL' not in inquiry['issues']:inquiry['issues'].append('SOURCE_TEXT_PARTIAL')
            _confirm(inquiry)
            if changed or inquiry['status']!=before['status'] or kind=='open':
                inquiry['version']+=1
                inquiry['updated_message_id']=message['message_id']
                inquiry['updated_at']=message['message_time']
                revision={'version':inquiry['version'],'message_id':message['message_id'],'fields':copy.deepcopy(inquiry['fields']),
                          'status':inquiry['status'],'changed_fields':changed,'field_sources':copy.deepcopy(inquiry['field_sources'])}
                inquiry['history'].append(revision);inquiry['history']=inquiry['history'][-2:]
                changes.append({'event_type':kind,'inquiry_id':target,'revision':revision})
            state['focus_id']=target
            if kind in ('open','update'):
                state['last_topic']='inquiry'
                pending=state.get('pending_question') or {}
                answered=pending.get('question_field') in changed
                field=pending.get('question_field')
                if not answered and field in event.get('fields',{}) and inquiry['fields'].get(field) is not None:
                    try:_check_field(field,inquiry['fields'][field],[message],state,inquiry,event);answered=True
                    except ContextError:pass
                if kind=='open' or (pending.get('target_id') in (None,target) and answered):
                    state['pending_question']=None
        if split_parent and not _split_conserved(state, message, split_amounts):
            return _split_conflict(original, message)
        state['version']+=1;state['last_message_id']=message['message_id'];state['last_message_time']=message['message_time']
        state['seen_message_ids']=(state.get('seen_message_ids',[])+[message['message_id']])[-200:]
        # Keep evidence referenced by current fields and offers plus recent context.
        needed={q['source_message_id'] for q in state['quotes']}
        for quote in state['quotes']:
            for proof in quote.get('field_sources',{}).values():needed.update(proof.get('message_ids',[]))
        for inquiry in state['inquiries']:
            for proof in inquiry['field_sources'].values():needed.update(proof.get('message_ids',[]))
        # 幂等判重需要完整摘要。旧消息仍在 seen_message_ids 内时保留可核对的来源。
        needed.update(state['seen_message_ids'])
        needed.update(state.get('message_quote_links',{}))
        state['sources']={mid:s for mid,s in state['sources'].items() if mid in needed}
        state.pop('explicit_split',None)
        state.pop('explicit_follow_on',None)
        return _state_output(state,changes,message)
    except ContextError as error:
        original.setdefault('issues',[]).append({'message_id':message['message_id'],'code':str(error)})
        original['issues']=original['issues'][-20:]
        if str(error) in MODEL_FORMAT_ERRORS:
            out=_state_output(original,[],message,'needs_clarification')
            return out
        targets={e.get('target_id') for e in events if isinstance(e,dict) and e.get('target_id')}
        targets.intersection_update(i['inquiry_id'] for i in original['inquiries'])
        original.setdefault('blocked_inquiries',{}).update({i['inquiry_id']:message['message_id'] for i in original['inquiries']
            if i['status']!='cancelled' and (not targets or i['inquiry_id'] in targets)})
        out=_state_output(original,[],message,'needs_clarification')
        out['final_results']=[]
        return out


def _message_model_view(message):
    keys = ("message_id", "conversation_id", "source_account_id", "sender_id", "message_time",
            "message_direction", "raw_text", "content_type", "conversation_type", "source_text_complete",
            "reply_to_message_id", "target_quote_id", "reference_source_account_id", "reference_conversation_id")
    result = {k: message[k] for k in keys if message.get(k) is not None}
    if result.get("source_text_complete") is True:
        result.pop("source_text_complete", None)
    if result.get("content_type") == "text":
        result.pop("content_type", None)
    reference = message.get("reply_reference")
    if isinstance(reference, dict):
        ref_v = {k: reference[k] for k in ("message_id", "source_account_id", "conversation_id", "status") if reference.get(k) is not None}
        if ref_v:
            result["reply_reference"] = ref_v
    return result


def _slim_prompt_fields(fields):
    if not isinstance(fields, dict):
        return {}
    out = {}
    for k, v in fields.items():
        if k not in CONTEXT_FIELDS and k not in ('min_ticket_wan', 'ticket_label', 'collateral_types', 'rating_requirement_raw'):
            continue
        if v is None or v == '' or v == [] or v == {}:
            continue
        out[k] = v
    return out


def _slim_field_sources(fs):
    if not isinstance(fs, dict):
        return {}
    out = {}
    for k, p in fs.items():
        if k not in CONTEXT_FIELDS:
            continue
        if isinstance(p, dict):
            mids = p.get('message_ids') or []
            qid = p.get('quote_id')
            if qid:
                out[k] = {'message_ids': mids, 'quote_id': qid}
            elif mids:
                out[k] = mids
        elif isinstance(p, list) and p:
            out[k] = p
    return out


def model_prompt_payload(message, state, history=None):
    message = validate_message(copy.deepcopy(message))
    state = load_state(state, message)
    history = history or []
    reply_ref = message.get('reply_reference')
    reply_mid = message.get('reply_to_message_id') or (reply_ref.get('message_id') if isinstance(reply_ref, dict) else None)
    pinned_refs = {
        state.get('focus_id'), state.get('focus_inquiry_id'), state.get('focus_quote_id'),
        (state.get('pending_question') or {}).get('target_id'), message.get('target_quote_id'),
    }
    if reply_mid:
        pinned_refs.update((state.get('message_quote_links') or {}).get(reply_mid) or ())
    bqs = state.get('business_quotes') if isinstance(state.get('business_quotes'), dict) else {}
    for ref_id in list(pinned_refs):
        rec = bqs.get(ref_id)
        if isinstance(rec, dict) and rec.get('entity_id'):
            pinned_refs.add(rec['entity_id'])
    if reply_mid:
        for bq_id, rec in bqs.items():
            if isinstance(rec, dict) and reply_mid in (rec.get('message_ids') or ()):
                pinned_refs.add(bq_id)
                if rec.get('entity_id'):
                    pinned_refs.add(rec['entity_id'])
    pinned_refs.discard(None)
    pinned_refs.discard('')

    valid_history = []
    tail_hist_start = max(0, len(history) - 8)
    for idx, old in enumerate(history):
        is_ref_hist = bool(reply_mid and old.get('message_id') == reply_mid)
        if idx < tail_hist_start and not is_ref_hist:
            continue
        if _privacy_filtered(old) or ((state.get('sources') or {}).get(old.get('message_id')) or {}).get('diagnostic_only'):
            continue
        if old.get('conversation_id') == message['conversation_id'] and old.get('source_account_id') == message['source_account_id'] and (_date(old) in (state['business_date'], _date(message))) and (_instant(old) <= _instant(message)):
            item = {k: old.get(k) for k in ('message_id', 'sender_id', 'message_direction', 'message_time', 'raw_text') if old.get(k) is not None}
            cap = 2500 if is_ref_hist else 800
            if len(item.get('raw_text') or '') > cap:
                item['raw_text'] = item['raw_text'][:cap]
                item['history_text_truncated'] = True
            valid_history.append(item)

    all_current = _state_output(state, [], message)['current_results']
    tail_inq_start = max(0, len(all_current) - 8)
    current_view = []
    for idx, inquiry in enumerate(all_current):
        is_pinned_inq = (
            inquiry.get('inquiry_id') in pinned_refs
            or inquiry.get('business_quote_id') in pinned_refs
            or inquiry.get('status') in ('draft', 'needs_clarification')
            or bool(reply_mid and reply_mid in (inquiry.get('created_message_id'), inquiry.get('updated_message_id')))
        )
        if idx < tail_inq_start and not is_pinned_inq:
            continue
        if is_pinned_inq:
            if inquiry.get('source_quote_id'):
                pinned_refs.add(inquiry['source_quote_id'])
            rate_proof = (inquiry.get('field_sources') or {}).get('rate_pct')
            if isinstance(rate_proof, dict) and rate_proof.get('quote_id'):
                pinned_refs.add(rate_proof['quote_id'])
        iq_row = {
            'inquiry_id': inquiry.get('inquiry_id'),
            'version': inquiry.get('version'),
            'status': inquiry.get('status'),
            'fields': _slim_prompt_fields(inquiry.get('fields')),
        }
        fs_slim = _slim_field_sources(inquiry.get('field_sources'))
        if fs_slim:
            iq_row['field_sources'] = fs_slim
        if inquiry.get('missing_fields'):
            iq_row['missing_fields'] = inquiry['missing_fields']
        if inquiry.get('issues'):
            iq_row['issues'] = inquiry['issues']
        if inquiry.get('counterparty_sender_id'):
            iq_row['counterparty_sender_id'] = inquiry['counterparty_sender_id']
        current_view.append(iq_row)

    active_quotes = [q for q in state['quotes'] if q.get('status') not in ('cancelled','withdrawn') and not q.get('superseded_by_quote_id')]
    latest_by_td = {}
    for q in active_quotes:
        qf = q.get('fields') or {}
        if qf.get('tenor'):
            latest_by_td[(qf.get('tenor'), qf.get('funding_direction'))] = q.get('quote_id')
    latest_td_ids = set(latest_by_td.values())
    tail_quote_start = max(0, len(active_quotes) - 10)
    quotes = []
    for idx, q in enumerate(active_quotes):
        is_pinned_q = (
            q.get('quote_id') in pinned_refs
            or q.get('business_quote_id') in pinned_refs
            or q.get('quote_id') in latest_td_ids
            or bool(reply_mid and q.get('source_message_id') == reply_mid)
        )
        if idx < tail_quote_start and not is_pinned_q:
            continue
        item = {k: q.get(k) for k in ('quote_id', 'source_message_id', 'message_time', 'message_direction', 'sender_id') if q.get(k) is not None}
        if q.get('source_text_complete') is False:
            item['source_text_complete'] = False
        if q.get('min_ticket_wan') is not None:
            item['min_ticket_wan'] = q['min_ticket_wan']
        if q.get('unresolved_quote_conditions'):
            item['unresolved_quote_conditions'] = True
        item['fields'] = _slim_prompt_fields(q.get('fields'))
        smid = q.get('source_message_id')
        qfs = {k: p.get('message_ids', []) for k, p in q.get('field_sources', {}).items()
               if k in CONTEXT_FIELDS and p.get('message_ids') and p.get('message_ids') != [smid]}
        if qfs:
            item['field_sources'] = qfs
        quotes.append(item)

    profile = extract_identity_profile(message, state)
    local_inst = str(profile.get('canonical_name') or '华夏理财').strip() or '华夏理财'
    return _model_projection({'current_message': _message_model_view(message), 'state_version': state['version'], 'inquiries': current_view, 'focus_id': state.get('focus_id'), 'pending_question': state.get('pending_question'), 'quotes': quotes, 'recent_messages': valid_history, 'local_institution': local_inst, 'confirmation_policy': 'complete_evidence_backed_terms'})


def finish_context(model_output,message_json,state_json):
    message=_json(message_json);state=_json(state_json) if state_json else None
    try:
        raw=model_output.strip() if isinstance(model_output,str) else model_output
        if isinstance(raw,str):
            raw=re.sub(r'^```(?:json)?\s*|\s*```$','',raw.strip())
            parsed=json.loads(raw)
        else:parsed=raw
        if not isinstance(parsed,dict):raise ContextError('MODEL_EVENT_OBJECT_REQUIRED')
        output=apply_events(message,state,parsed.get('events'))
    except (ValueError,TypeError,KeyError,AttributeError,OverflowError) as exc:
        message=validate_message(message);state=load_state(state,message)
        code=type(exc).__name__ if not isinstance(exc,ContextError) else str(exc)
        if isinstance(exc,json.JSONDecodeError) or code in MODEL_FORMAT_ERRORS:
            # Unparseable / malformed model output: issue only, established inquiries are untouched.
            output=_state_output(state,[],message,'needs_clarification')
            output['issues']=[{'message_id':message['message_id'],'code':code}]
        else:
            state.setdefault('blocked_inquiries',{}).update({i['inquiry_id']:message['message_id'] for i in state['inquiries'] if i['status']!='cancelled'})
            output=_state_output(state,[],message,'needs_clarification')
            output['final_results']=[];output['issues']=[{'message_id':message['message_id'],'code':type(exc).__name__}]
    return {'result_json':json.dumps({k:v for k,v in output.items() if k!='state'},ensure_ascii=False,allow_nan=False),
            'state_json':json.dumps(output['state'],ensure_ascii=False,allow_nan=False),'processing_status':output['processing_status']}
