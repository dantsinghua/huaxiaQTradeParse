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
CG_DEAL_DOCUMENT = _cg_re.compile(r'成交(?:单号?|记录|回报|明细|价格?|编号|金额|信息|确认单|数量|量|结果)|交易(?:编号|流水号)')
# 单要素应答（利率OK/金额没问题/期限可以/价格OK…）: agreeing on one term is never a deal confirmation or review release.
CG_TERM_WORDS = r'(?:利率|价格|价钱|价|金额|量|数量|期限|天数|账户|户名|户|对手|押品|押券|券|清算|方向)'
CG_SINGLE_TERM_ACK_WORD = (
    r'(?:ok(?:k+|de|la|ay|a|的)?|hao(?:de|d|le|da|ba|ya)?|ouke|xing(?:de|ba)?|keyi(?:de)?|shoudao|meiwenti|enen|'
    r'可以|没问题|行|好[的滴嘞]?|收到|同意|认可|合适|能接受|接受|满足|对[的]?|没毛病|也?可以|都?行)(?:的|啦|啊|呀|吧)?'
)
CG_MEDIA_TAG = _cg_re.compile(r'\[/(?:pic|image|file|face)/[^\]]*\]', _cg_re.I)


def cg_no_numeric_question(message):
    """G8: a question that carries no number ("信用隔夜还出？") asks; it neither opens nor changes a record."""
    raw = _cg_text(message)
    return bool(raw) and bool(CG_QUESTION.search(raw)) and not CG_NUMERIC.search(raw)


def cg_no_numeric_volume_change(message):
    """G9: "我加量 稍等" announces a volume change without a value; the record is kept as is."""
    raw = _cg_text(message)
    return bool(CG_VOLUME_CHANGE.search(raw)) and not CG_NUMERIC.search(raw)


_CG_COND_TAIL = (
    r'(?<![这那])只要(?!\s*\d+(?:\.\d+)?\s*(?:kw|k|w|e|亿元?|万元?)(?:\s|$|[。！!~～]))|'
    r'万一|除非|一旦|等.{0,12}(?:确认|同意|批准|通过|审批|回话|通知)|(?:没|未|不)(?:通过|批准|同意)'
)
CG_CONDITIONAL = _cg_re.compile(r'如果|要是|假如|假设|如若|若|倘若|前提|的话|' + _CG_COND_TAIL)
CG_CONDITION = _cg_re.compile(
    r'如果|假如|假设|假定|如若|要是|一旦|若|倘若|前提|除非|的话|暂缓|待定|禁止|考虑|打算|搁置|再(?:看|说|议|想)|'
    + _CG_COND_TAIL + r'|'
    r'(?:尚?未|还?没(?:有)?|待)(?:决定|确定|确认|定下|执行)|(?<!行)不(?:行|合适|妥|执行|同意|允许)|'
    r'(?:^|[，,；;。\n])\s*(?:暂时|先|暂)?(?:不要|别动|不动|不改)\s*(?=[，,；;。\n]|$)')
CG_INSTRUCTION_QUESTION = _cg_re.compile(
    r'[?？]|吗|是否|能否|可否|要不要|行不行|可以不|可不可以|行不$|好不好|'
    r'(?:行|可以|合适)么|(?:可以|合适)吧|(?<!^)(?:(?<![，,；;。\s])行吧|行吧(?=[?？~～!！。\s]*$))'
)
CG_NEW_ORDER = _cg_re.compile(r'另起|另开|新开|另来一笔|另一笔|新询价|新报价')
CG_INSTRUCTION = _cg_re.compile(
    r'取消|撤销|作废|撤单|改|换券|更正|调整|加量|减量|上调|下调|上浮|下浮|'
    r'(?:加|减|多发|少发|涨|降|[+\-＋－])\s*\d|清算|结算|交收|T\s*\+|'
    r'(?:押|压)\s*(?:AAA|AA\+?)?\s*(?:券|利率|信用|存单|国债|地方债|同业存单|CD)', _cg_re.I)
CG_ANY_INSTRUCTION = _cg_re.compile(CG_INSTRUCTION.pattern + '|' + CG_NEW_ORDER.pattern, _cg_re.I)
CG_NEGATED = _cg_re.compile(
    r'(?:不(?:要|用|能|想|必|许|需要|打算|考虑|是)?|别|勿|无需|没(?!有?(?:问题|毛病|事|关系))有?|未)'
    r'[^，,；;。\n]{0,20}?(?:' + CG_ANY_INSTRUCTION.pattern + r'|成交|换|押|加|减|变更|替换|新增|done)', _cg_re.I)
CG_NONASSERTIVE = _cg_re.compile('|'.join((CG_CONDITION.pattern, CG_INSTRUCTION_QUESTION.pattern, CG_NEGATED.pattern)), _cg_re.I)
CG_KEEP = _cg_re.compile(r'保持|不变|不动|别动|原价|沿用')
CG_FIELD = _cg_re.compile(
    r'(?P<rate>利率|价格|报价|年化|bp|%)|(?P<amount>金额|本金|总量|加量|减量)|'
    r'(?P<tenor>期限|天数)|(?P<settlement>清算|结算|交收|T\s*\+)|'
    r'(?P<account>户名|账户|产品户|交易员)|(?P<cancel>取消|撤销|作废|撤单)', _cg_re.I)
CG_CLAUSE_BOUNDARY = _cg_re.compile(
    r'([，,；;。\n]|(?:但是|但|不过|而|只是)(?=\s*(?:价格|利率|价|金额|本金|期限|户名|账户|交易员|券|总量|清算|第))|'
    r'(?:并且|且|同时|以及)(?=[^，,；;。\n]{0,48}(?:改|调整|取消|撤销|押)))')
CG_ORDINAL = _cg_re.compile(
    r'第\s*([1-9]\d{0,2}|[一二两三四五六七八九十]{1,3})\s*[笔档条]|'
    r'前者|后者|前一[笔档]|后一[笔档]|最后一[笔档]|(?<!\w)[1-9]\d{0,2}号[那这]笔')


def cg_ordinal(token, size):
    if '号' in token:
        token = token.split('号', 1)[0]
    if token.isascii():
        return int(token)
    if token in ('前者', '前一笔', '前一档', '后者', '后一笔', '后一档'):
        return (1 if token.startswith('前') else 2) if size == 2 else 0
    if token.startswith('最后'):
        return size
    chars = '零一二三四五六七八九'
    token = token.replace('两', '二')
    if '十' in token:
        a, _, b = token.partition('十')
        if len(a) <= 1 and len(b) <= 1 and '十' not in a + b:
            return (chars.index(a) if a else 1) * 10 + (chars.index(b) if b else 0)
    return chars.index(token) if len(token) == 1 and token in chars else 0


def cg_ordinals(text, size=2):
    return {cg_ordinal(m[1] or m[0], size) for m in CG_ORDINAL.finditer(text)}


def cg_action_text(raw):
    """按分句屏蔽否定动作，保留分隔符和原文位置，供定位和提取共用。"""
    parts = CG_CLAUSE_BOUNDARY.split(raw or '')
    for index in range(0, len(parts), 2):
        if CG_NEGATED.search(parts[index]) or CG_KEEP.search(parts[index]):
            parts[index] = ' ' * len(parts[index])
    return ''.join(parts)


def cg_action_clauses(raw):
    """保留实际动作分句，排除只说明另一笔维持原状的分句。"""
    parts = CG_CLAUSE_BOUNDARY.split(raw or '')[::2]
    return [c.strip() for c in parts if c.strip() and not (CG_KEEP.search(c) or CG_NEGATED.search(c))]


_CG_EXCL_STOP = r'(?:都|全部|全都|所有|均|一起|其余|其他|其它|剩下|剩余|别的|(?<![a-zA-Z])all(?![a-zA-Z]))'
CG_EXCEPTION_CLAUSE = _cg_re.compile(
    r'(?<![扣解免排消去])除(?:了|开|去|掉)?[^，,；;。\n]*(?:以外|之外|外)'
    r'|(?<![扣解免排消去])除(?:了|开|去|掉)(?:(?!' + _CG_EXCL_STOP + r')[^，,；;。\n])*'
    r'|[^，,；;。\n]{1,20}(?:以外|之外)',
    _cg_re.I,
)
CG_EXCEPTION_MARK = _cg_re.compile(r'(?<![扣解免排消去])除(?:了|开|去|掉)?|以外|之外|其余|其他|其它|剩下|剩余|别的')
_CG_EXPLICIT_EXCL = _cg_re.compile(r'(?<![扣解免排消去])除(?:了|开|去|掉)?[^，,；;。\n]{1,30}(?:以外|之外|外)|(?<![扣解免排消去])除(?:了|开|去|掉)|以外|之外')
_CG_REST_MARK = _cg_re.compile(r'其余|其他|其它|剩下|剩余|别的')
_CG_THIRD_PARTY_OTHER = _cg_re.compile(r'(?:其他|其它|别的)\s*(?:机构|银行|券商|对手|家|市场|同业|交易方|资管|理财|基金)')
CG_EXCEPTION_SOME = _cg_re.compile(r'其中\s*(?:[一二两三四五六七八九十]|\d{1,3})\s*(?:笔|档)')
CG_COLLECTIVE_WORD = _cg_re.compile(
    r'全部|全都|所有|都|均|一起|(?<![a-z])all(?![a-z])|'
    r'全(?=\s*(?:成交|改|清算|结算|交收|[今明]|T|要|点|给|撤|取消|done|可以|行|ok))', _cg_re.I)
CG_COLLECTIVE_ACTION = _cg_re.compile(
    r'成交|done|敲定|发前台|改|调|换|更正|清算|结算|交收|T\s*\+|[今明][天日]|要|点|给|拿|收|撤|取消|作废|'
    r'可以|行|好|ok|确认|[0-9]', _cg_re.I)
CG_EXCEPTION_KEEP = _cg_re.compile(r'原来|原先|之前|照旧|一样|同上|维持|按原')
_CG_SUBSTANTIVE_CHANGE = _cg_re.compile(
    r'改(?:回|成|为|到|用)?|调(?:整|到|至)?|换(?:成|为|券)?|更正|加量|减量|撤销?|取消|作废|成交|done|发前台|敲定|给|要|点|拿',
    _cg_re.I,
)


def cg_partial_exception(raw):
    """局部例外（“除了第一笔都成交”“除第一笔外改1.9%”“第一笔不要，剩下改1.9%”“其余都改…”“其中一笔…”）不是完整的整组指令，只能逐笔确认。"""
    text = cg_strip_broker(raw)
    if not text or len(text) > 400:
        return False
    cleaned = _CG_THIRD_PARTY_OTHER.sub(lambda m: ' ' * len(m[0]), text)
    if CG_EXCEPTION_SOME.search(cleaned):
        return True
    if not CG_EXCEPTION_MARK.search(cleaned):
        return False
    has_explicit_excl = bool(_CG_EXPLICIT_EXCL.search(cleaned))
    for clause in CG_CLAUSE_BOUNDARY.split(cleaned)[::2]:
        body = CG_EXCEPTION_CLAUSE.sub(' ', clause).strip()
        if not body:
            continue
        is_change = bool(_CG_SUBSTANTIVE_CHANGE.search(body))
        is_keep_only = bool((CG_KEEP.search(body) or CG_EXCEPTION_KEEP.search(body)) and not is_change)
        is_negated = bool(CG_NEGATED.search(body))
        if is_negated or is_keep_only:
            continue
        if CG_COLLECTIVE_WORD.search(body) and CG_COLLECTIVE_ACTION.search(body):
            return True
        if is_change and (has_explicit_excl or _CG_REST_MARK.search(body)):
            return True
    return False


def cg_target_selector(text):
    """只用动作之前的既有要素定位，修改后的账户或期限是新值。"""
    # “除了第一笔”/“除第一笔外”里的序数和户名是被排除的对象，不能作为目标。
    text = CG_EXCEPTION_CLAUSE.sub(lambda m: ' ' * len(m[0]), text or '')
    # “只改甲户那笔”/“刚才只改第一笔X”/“调整第二笔利率为1.85%”中的甲户/第二笔是目标。“改为甲户”中的甲户是新值。
    text = _cg_re.sub(
        r'^\s*(?:(?:刚才|刚刚|前面|上面|麻烦|请|那|先|还是|把|将)[ \t]*)*'
        r'(?:只|仅)?(?:改|调整|更正|修改)(?!\s*(?:[成为到至\d]|隔夜|O/N|ON|(?:本方|我方|对手)?(?:户|户名|账户)[为成]))',
        '', text,
    )
    return _cg_re.split(r'改|更正|调整|换成|减至|降至|加到|变为|增加|减少|合计|总计', text, maxsplit=1)[0]


def cg_nonassertive_instruction(raw):
    """否定、询问和假设不能触发撤销、改量、改价、改期限、清算或押券。"""
    text = raw or ''
    if (CG_CONDITIONAL.search(text) or CG_CONDITION.search(text)) and _cg_re.search(r'成交|done|敲定|发前台', text, _cg_re.I):
        return True
    if not CG_ANY_INSTRUCTION.search(text):
        return False
    if CG_CONDITION.search(text) or CG_CONDITIONAL.search(text) or CG_INSTRUCTION_QUESTION.search(text):
        return True
    if not (CG_NEGATED.search(raw) or CG_KEEP.search(raw)):
        return False
    # 不把同一动作的前后矛盾当成指令，也不让一个字段的否定吞掉另一个字段的明确修改。
    denied = [(cg_ordinals(c), {m.lastgroup for m in CG_FIELD.finditer(c)})
              for c in CG_CLAUSE_BOUNDARY.split(raw)[::2] if CG_NEGATED.search(c) or CG_KEEP.search(c)]
    active = [c for c in cg_action_clauses(raw) if CG_ANY_INSTRUCTION.search(c)]
    for clause in active:
        ordinals = cg_ordinals(clause)
        fields = {m.lastgroup for m in CG_FIELD.finditer(clause)}
        for other, blocked in denied:
            if fields & blocked and (not ordinals or not other or ordinals & other):
                return True
    return all(_cg_re.match(r'^(?:改|调整)[成到为至]', c) for c in active)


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
    text = CG_MEDIA_TAG.sub(' ', cg_strip_broker(raw)).strip()
    if not text or CG_NUMERIC.search(text):
        return False
    core = _cg_re.sub(CG_DECOR + '+', '', text)
    if not core or len(core) > 64:
        return False
    return bool(_cg_re.fullmatch(
        r'(?:(?:这[个笔]?|那[个笔]?)?' + CG_TERM_WORDS + r'(?:也|都|这边|那边|还)?' + CG_SINGLE_TERM_ACK_WORD + r')+',
        core, _cg_re.I))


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


def cg_non_account_reply(value):
    """日历、纯编号、否定和过程性话语都不是对手报出的产品名。"""
    text = str(value or '').strip().rstrip('。!！~～ ')
    return bool(
        _cg_re.fullmatch(r'(?:[今明昨后前][天日]?|[本下上]周|本月|下月|周[一二三四五六日天])?'
                         r'(?:\d+|[零一二三四五六七八九十]+)(?:(?:年|月)[\d一二三四五六七八九十]+){0,2}[日号]', text)
        or _cg_re.fullmatch(r'(?:我|我们|对方|你|您|这边)?(?:再|先|还|暂时|暂)?'
                            r'(?:不要|不是|不用|不走|不做|不发|还没|没定|没确定|未定|未确认|取消|撤销|否认|拒绝|等我|稍等|稍后|待定|等待|问问|问下|问一下|看看|看下|看一下|核实|确认一下|考虑)'
                            r'(?!\d)(?:[\w（）()—－-]{0,48})(?:号|宝|专户|产品|计划|组合|年金|理财|基金|证券|银行|户)', text))


def cg_account_shape_ok(value, state):
    """G10: an account value must look like an account: a known account, or a name carrying a product /
    account feature word; never a question, an acknowledgement or a bare direction / tenor / asset word."""
    value = str(value or '').strip()
    if not value or cg_non_account_reply(value):
        return False
    bare = _cg_re.sub(r'[\s~～。，,.!！]+', '', value)
    if (CG_ACCOUNT_QUESTION.search(value) or CG_DEAL_DOCUMENT.search(value)
            or cg_is_ack(bare) or cg_is_decoration(bare) or CG_ACCOUNT_NOT_NAME.fullmatch(bare)):
        return False
    if value in cg_known_accounts(state):
        return True
    if _cg_re.search(r'[\u4e00-\u9fa5A-Za-z]{2,}\s*[0-9一二三四五六七八九十]+$', value):
        return True  # product series name such as "金穗9" / "汇盈2"
    return any(marker in value for marker in CG_ACCOUNT_MARKERS)


def cg_asset_class_only(value):
    """押品类别及其口语尾词不能作为产品户。带产品名称、期号或户名的短语由账户规则处理。"""
    label = _cg_re.sub(r'[\s~～。，,.!！]+', '', str(value or ''))
    return bool(CG_ACCOUNT_NOT_NAME.fullmatch(label) and _cg_re.search(
        r'债|券|信用|利率|存单|CD|城投|二级|永续|AAA|AA\+?', label, _cg_re.I))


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
        if single_term_ack and kind in ('open', 'update', 'ambiguous', 'cancel', 'ack'):
            actions.append('G11_SINGLE_TERM_ACK:' + kind)
            continue
        fields = event.get('fields')
        if kind == 'quote' and (fields is None or isinstance(fields, dict) and not any(
                fields.get(k) is not None for k in ('tenor', 'amount_wan', 'rate_pct'))):
            actions.append('DROP_EMPTY_QUOTE')
            continue
        if kind == 'update' and fields is None:
            fields = {}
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
        if (kind == 'update' and target is not None and fields and set(fields) <= {'rate_pct', 'amount_wan'}
                and not event.get('clear_fields') and not event.get('amount_delta_wan')
                and not CG_NUMERIC.search(raw) and not CG_RESOLUTION.search(raw)
                and not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id'))
                and not target.get('issues') and target.get('inquiry_id') not in ((state or {}).get('blocked_inquiries') or {})
                and all(target_fields.get(k) == v for k, v in fields.items())):
            # 无新数值的重复陈述不应重置待核状态。与旧值不同的建议仍交给原始证据校验处理。
            actions.append('DROP_UNSUPPORTED_NUMERIC_UPDATE')
            continue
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
# 编号后的冒号只有不接数字时才算中介编号分隔符：「国利 10:30 出隔夜」里的 10:30 是时间，不能剥。
CG_BROKER_NUM_SEP = r'(?:[)）]|[:：](?!\s*\d))'
CG_BROKER_PREFIX = _cg_re.compile(
    r'^\s*(?:[【\[]\s*' + CG_BROKER_NAMES + r'\s*[】\]]|' + CG_BROKER_NAMES
    + r'\s*(?:\d{1,3}\s*' + CG_BROKER_NUM_SEP + r'|[)）:：])|' + CG_BROKER_NAMES + r'(?=\s*\d{1,2}\s*[:：]\s*\d)|'
    + CG_BROKER_NAMES + r'\s+(?=\S))\s*')
CG_BROKER_TAG_ANYWHERE = _cg_re.compile(r'[【\[]\s*' + CG_BROKER_NAMES + r'\s*[】\]]')
CG_BROKER_SUFFIX = _cg_re.compile(r'(?:^|\s+)' + CG_BROKER_NAMES + r'\s*$')
CG_AFTER_BROKER_NUM = _cg_re.compile(r'^\s*\d{1,3}\s*' + CG_BROKER_NUM_SEP + r'\s*')
CG_FACE = r'\[/face/[^\]]*\]'
CG_DECOR = r'(?:' + CG_FACE + r'|[\s,，.。!！~～、…·:：;；\-—^_]|[哈呀啊哦噢呢啦嘞滴哒吧嗷呐呗嘛])'
# 应答词的可选尾字不能与 CG_DECOR 重叠，否则「好滴好滴…X」每段有两种拆法，回溯呈 O(2^N)。
# 滴嘞哒吧呀 等语气字已在 CG_DECOR 中，「好滴」「对滴」由 好/对 + 装饰匹配；
# 「是」单独不算应答，只有「是的」「是滴」才算；滴由 CG_DECOR 消费，这里只用前瞻避免重叠。
_CG_ACK_CN = r'(?:好(?:的)?|ok(?:的)|嗯|行|可以|收到|没问题|是(?:的|(?=滴))|对(?:的)?|欧克)'
_CG_ACK_ASCII = r'(?:hao(?:de|d|le|da|ba|ya)?|ok(?:de|la|ay|a)?|ouke|xing(?:de|ba)?|keyi(?:de)?|shoudao|meiwenti|enen|1)'
CG_ACK_WORD = r'(?:' + _CG_ACK_CN + r'|(?<![A-Za-z0-9])' + _CG_ACK_ASCII + r'(?![A-Za-z0-9]))'
CG_ACK = _cg_re.compile(
    r'(?:' + CG_DECOR + r')*' + CG_ACK_WORD + r'(?:(?:' + CG_DECOR + r')*' + CG_ACK_WORD + r')*(?:' + CG_DECOR + r')*',
    _cg_re.I,
)
CG_DECORATION_ONLY = _cg_re.compile(r'(?:' + CG_DECOR + r')*')
CG_DEAL_INTENT = _cg_re.compile(
    r'(?:我|那|就|那就|ok|好)?(?:还)?(?:点|点吧|点了|点你|要|要了|要吧|我要|拿|拿了|我拿|收|收了|给你|给你吧|给你了|给我|给我吧|出给你|tkn|taken|gvn|given|done|成交|成交吧|成交了|走|走吧)(?:吗|不)?', _cg_re.I)
CG_DEAL_NEGATION = _cg_re.compile(
    r'不|别|没法|拿不了|不行|算了|\bref\b|撤|[?？]|吗|是否|如果|假如|假设|如若|要是|若是?|倘若|前提|的话|' + _CG_COND_TAIL,
    _cg_re.I,
)
CG_NUMERIC_TOKEN = _cg_re.compile(r'[0-9０-９]+(?:\.[0-9]+)?\s*(?:%|bp|BP|kw|KW|[eEwWkK]|亿|万)?')


def _cg_strip_broker_line(line):
    previous = None
    while previous != line:
        previous = line
        nxt = CG_BROKER_PREFIX.sub('', line, count=1)
        if nxt != line:
            line = CG_AFTER_BROKER_NUM.sub('', nxt, count=1)
    if CG_BROKER_TAG_ANYWHERE.search(line):
        line = CG_BROKER_TAG_ANYWHERE.sub(' ', line)
        line = _cg_re.sub(r'[ \t]{2,}', ' ', line)
    previous = None
    while previous != line:
        previous = line
        line = CG_BROKER_SUFFIX.sub('', line)
    return line.strip()


def cg_strip_broker(raw):
    """A broker name / numbered broker prefix / bracketed broker tag is decoration (AGENTS.md)."""
    text = str(raw or '').replace('\xa0', ' ')
    if '\n' not in text:
        return _cg_strip_broker_line(text)
    cleaned = [_cg_strip_broker_line(line) for line in text.splitlines()]
    return '\n'.join(line for line in cleaned if line).strip()


def cg_is_ack(raw):
    """Only confirmation words plus decoration, no price / amount / bond."""
    text = CG_MEDIA_TAG.sub(' ', cg_strip_broker(raw)).strip()
    if not text:
        return False
    # 长度熔断 + 连续重复应答词字符归一化，彻底消除 O(2^N) ReDoS
    if len(text) > 64:
        return False
    # 7 位以上连续的 1 是数字（量/编号），不是应答「1」，须在折叠前拦截。
    if _cg_re.search(r'1{7,}', text):
        return False
    folded = _cg_re.sub(r'嗯+', '嗯', text)
    folded = _cg_re.sub(r'(?<![A-Za-z0-9])1{2,6}(?![A-Za-z0-9])', '1', folded)
    folded = _cg_re.sub(r'(?i)(?<![A-Za-z0-9])o+k+(?=(?:[\s,，.。!！~～、…·:：;；\-—^_的哈呀啊哦噢呢啦嘞滴哒吧嗷呐呗嘛]|$))', 'ok', folded)
    return bool(CG_ACK.fullmatch(folded))


def cg_collateral_issuer_only(text, institution):
    """逐处核对机构在原句中的角色。只有每处都用于说明押品时才视作发行人。"""
    if not isinstance(institution, str) or not institution or institution not in text:
        return False
    for match in _cg_re.finditer(_cg_re.escape(institution), text):
        before = text[max(0, match.start() - 24):match.start()]
        after = text[match.end():match.end() + 16]
        if _cg_re.search(r'(?:对手方?|交易对手|对方|收款方|付款方|融入方|融出方)\s*(?:是|为|[:：])?\s*$', before):
            return False
        if (_cg_re.search(r'(?:质押券?|押品|押券?|压券?|发行人|发行机构|主体)(?:发行机构|发行人|主体)?'
                          r'\s*(?:只(?:收|要|押|认|接受)|仅(?:收|限)|是|为|[:：])?\s*$', before)
                or _cg_re.match(r'\s*(?:发行的?|的)?(?:同业存单|存单|金融债|债券|信用债|债)(?:可押|能押|可质押|作押品|做质押)', after)):
            continue
        return False
    return True


def cg_unbound_verification_ack(message, state):
    """没有验券对象时，单纯答应验券只记作应答，不从历史或模型补券。"""
    if (state.get('collateral_records') or message.get('source_text_complete') is False
            or message.get('content_type', 'text') != 'text'
            or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal'))):
        return False
    text = cg_strip_broker(message.get('raw_text') or '')
    if not text or len(text) > 64 or '券' not in text or _cg_re.search(r'\d|[?？]|\[/pic/', text, _cg_re.I):
        return False
    # 只去掉验券流程及其反馈这一主题。剩余部分必须是肯定语和装饰。
    topic = r'(?:验|兑|对|看)(?:一下|一波|看|对|下)?券(?:的?(?:结果|反馈|通知))?'
    rest, count = _cg_re.subn(r'(?:我们?|这边)?(?:先|来|再|发)?' + topic + r'(?:已收到|了)?', ' ', text, count=1)
    return bool(count and cg_is_ack(rest))


def cg_is_decoration(raw):
    text = cg_strip_broker(raw)
    return (not text) or bool(CG_DECORATION_ONLY.fullmatch(text))


def cg_negotiated_focus(message, before):
    """区分已由双方核齐要素的一笔和仍停在首轮的单方报价。焦点本身不构成成交依据。"""
    if (message.get('conversation_type') == 'group' or message.get('source_text_complete') is False
            or before.get('pending_question') or before.get('blocked_inquiries')
            or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot',
                                             'target_quote_id', 'target_ordinal'))
            or not _cg_re.fullmatch(r'(?:成交(?:了)?|done)[!！。\s]*',
                                    cg_strip_broker(message.get('raw_text') or '').strip(), _cg_re.I)):
        return None
    live = [x for x in before.get('inquiries', []) if x.get('status') not in ('cancelled', 'withdrawn')]
    candidates = [x for x in live if x.get('status') == 'confirmed']
    if len(live) < 2 or len(candidates) != 1:
        return None
    item = candidates[0]
    iid = item.get('inquiry_id')
    fields = item.get('fields') or {}
    if (not iid or iid != before.get('focus_id') or not item.get('business_quote_id')
            or any(fields.get(k) in (None, '') for k in (*CG_CORE, 'our_account_raw', 'counterparty_account_raw'))
            or not cg_bound_participant(item, message) or item.get('issues')
            or any(x.get('inquiry_id') == iid for x in before.get('deals', []))):
        return None
    previous = before.get('last_content') or {}
    if previous.get('kind') in ('modification', 'proposal', 'deal_intent'):
        return None
    sources = before.get('sources') or {}
    for other in live:
        proof_ids = {mid for proof in (other.get('field_sources') or {}).values()
                     if isinstance(proof, dict) for mid in proof.get('message_ids') or []}
        if other is item:
            sides = {sources.get(mid, {}).get('message_direction') for mid in proof_ids}
            if not {'sent', 'received'} <= sides:
                return None
        else:
            cf = other.get('fields') or {}
            if (other.get('status') != 'draft' or other.get('issues') or cf.get('our_account_raw')
                    or cf.get('counterparty_account_raw') or cf.get('tenor') in (None, fields['tenor'])
                    or proof_ids != {other.get('created_message_id')}
                    or other.get('updated_message_id') not in (None, other.get('created_message_id'))):
                return None
    return item


def cg_deal_intent(raw):
    """疑问式意向须等到下一句应答才生效。否定和条件句没有成交意向。"""
    text = cg_strip_broker(raw)
    if _cg_re.fullmatch(r'(?:你|你们|那|这笔)?\s*(?:还)?(?:点不点|要不要|拿不拿|收不收|(?:点|要|拿|收)吗)[?？!！。\s]*', text):
        return True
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
    if cg_is_ack(raw) or cg_is_decoration(raw) or cg_is_invitation(raw):
        return None
    entry = {'message_id': message.get('message_id'), 'kind': 'other'}
    if cg_is_single_term_ack(raw):
        # 只确认一个要素是新的上文。后续短答不能越过它确认整笔或变更。
        return entry
    if _cg_re.match(r'^\s*\[withdraw msg\]', raw, _cg_re.I):
        return entry
    pending = (out.get('message_analysis') or {}).get('pending_proposal')
    if isinstance(pending, dict) and pending.get('inquiry_id'):
        return dict(pending, message_id=message.get('message_id'), kind='proposal',
                    proposal_kind=pending.get('kind'))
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
        target = next((i for i in active if i.get('inquiry_id') == deal_target), None)
        if target is not None and not cg_bound_participant(target, message):
            return entry
        entry.update(proposer_id=message.get('sender_id'), proposer_direction=message.get('message_direction'))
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
CG_RATE_SHORTHAND = _cg_re.compile(r'^\s*(?!11(?!\d))(\d{2})\s*(?=[?？吗行要好可成]|$)')


CG_REPO_ORAL = _cg_re.compile(r'成交(?:了|哈|吧)?|done|发前台|前台已发|已成交|这笔定了|敲定', _cg_re.I)


def cg_is_ack_deal(raw):
    """明确成交词可带应答或装饰。点、拿等意向仍需等另一方确认。"""
    text = cg_strip_broker(raw)
    match = CG_REPO_ORAL.search(text)
    if not match or CG_DEAL_NEGATION.search(text):
        return False
    return all(CG_DECORATION_ONLY.fullmatch(part) or cg_is_ack(part)
               for part in (text[:match.start()], text[match.end():]))


def cg_standalone_oral_report(raw):
    """只报成交事实，不含应答、建议或发单请求。"""
    text = cg_strip_broker(raw).strip(' \t\r\n,，.。!！~～')
    return bool(CG_REPO_ORAL.fullmatch(text)) and text not in ('成交吧', '发前台')


def cg_question_offer_text(message, state, engine):
    """A question with explicit terms on unestablished fields is the proposer's own offer: return its
    declarative form (question tail removed) so the same rules as without \"可以吗\" apply, else None."""
    raw = str(message.get('raw_text') or '')
    text = cg_strip_broker(raw)
    if not text or not CG_PROPOSAL_QUESTION.search(text) or not CG_NUMERIC.search(text) or CG_NEW_REQUEST.search(text):
        return None
    if not [i for i in (state or {}).get('inquiries', []) if i.get('status') != 'cancelled']:
        return None
    base = raw.rstrip(' \t\r\n~～。.!！?？')
    stripped = _cg_re.sub(
        r'(?:可以吗|行吗|好吗|可以不|行不行|要不要|好不好|可不可以|行不|成不成|ok不|ok吗|吗)$',
        '', base, flags=_cg_re.I,
    ).rstrip(' \t,，').strip()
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


def cg_bound_participant(inquiry, message):
    """群聊中，提议和确认都要属于同一位已绑定的对手。"""
    if message.get('conversation_type') != 'group' or message.get('message_direction') == 'sent':
        return True
    return bool(message.get('sender_id') and inquiry.get('counterparty_sender_id') == message['sender_id'])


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
    if (CG_CONDITION.search(raw) or CG_NEGATED.search(raw)
            or _cg_re.search(r'不要了|不(?:拿|借|收|出|成交|做)|没(?:法|有)|未确认|尚未|暂不|再说', raw)):
        return {'blocked': 'NONASSERTIVE_PROPOSAL'}
    try:
        rates = list(dict.fromkeys(engine['_rates'](raw)))
        amounts = list(dict.fromkeys(engine['_amounts'](raw)))
        tenors = list(engine['_source_tenors'](raw))
    except Exception:  # noqa: BLE001 - unparsable text is not a proposal
        return None
    if (message.get('source_text_complete') is False
            or not engine['_exact_money_terms'](raw, amounts, rates)):
        return {'blocked': 'PROPOSAL_TERMS_UNCLEAR'}
    if len(rates) > 1 or len(amounts) > 1 or len(tenors) > 1:
        return None
    # 协商提议和正式修改使用相同的显式引用校验，不能因当前只有一笔询价就忽略无效引用。
    reference = globals().get('am_reference')
    if reference is None:
        from huaxia.context_amendments import am_reference as reference
    ref, supplied, error = reference(message)
    if error:
        return {'blocked': error}
    if supplied or message.get('target_quote_id') or message.get('target_ordinal') is not None:
        locate = globals().get('am_target')
        if locate is None:
            from huaxia.context_amendments import am_target as locate
        record, _, method = locate(message, state, engine)
        if not record:
            return {'blocked': method}
        if record.get('entity_type') != 'inquiry':
            return None
        target_id = record['entity_id']
        slot = message.get('target_ordinal')
        if slot is not None:
            linked = state.get('message_quote_links', {}).get(ref, []) if supplied else [
                i.get('business_quote_id') for i in active]
            if (type(slot) is not int or not 1 <= slot <= len(linked) or
                    linked[slot - 1] != record['quote_id']):
                return {'blocked': 'REFERENCE_TARGET_CONFLICT'}
        active = [i for i in active if i['inquiry_id'] == target_id]
        if not active:
            return {'blocked': 'TARGET_NOT_FOUND'}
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
    if not cg_bound_participant(target, message):
        return {'blocked': 'REFERENCE_PARTICIPANT_MISMATCH'}
    if target.get('inquiry_id') in state.get('blocked_inquiries', {}):
        return {'blocked': 'TARGET_UNRESOLVED'}
    fields = target.get('fields') or {}
    # 期限不同的询价问句不是旧单的要素提议。只有明确要求改期限时才允许更换。
    if (tenors and fields.get('tenor') not in (None, tenors[0]) and not _cg_re.search(
            r'改|换|更正|调(?:整|到|为)|期限.{0,5}(?:变|延长|缩短)', raw)):
        return {'blocked': 'REFERENCE_TARGET_CONFLICT'}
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
    whole = (set(terms) == {'amount_wan', 'rate_pct', 'tenor'} or cg_deal_intent(raw)
             or bool(_cg_re.search(r'成交|拍板|要不要|拿不拿|点不点', raw)))
    return {'inquiry_id': target.get('inquiry_id'), 'terms': terms, 'changed_terms': changed,
            'kind': 'modification' if changed else 'deal' if whole else 'term_check',
            'target_version': target.get('version'),
            'proposer_direction': message.get('message_direction'), 'proposer_id': message.get('sender_id'),
            'message_id': message.get('message_id')}
