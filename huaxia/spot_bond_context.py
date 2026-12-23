"""现券（Spot Bond）多券上下文归属、报价/询价ID生命周期与修改追踪引擎（纯标准库，可内嵌 Dify Code 节点）。

核心机制（参考资金 context_engine / context_amendments 与 xunjia-agent 槽位状态机）：
1. L1~L5 多券上下文归属阶梯：
   - L1_EXPLICIT_BOND：句中显式出现债券代码、债券全称或发行人/品种简称（如"农行永续"、"厦门"、"青山"、"银行的"、"二永"）；
   - L2_REPLY_REFERENCE：IM 引用回复消息ID（reply_to_message_id / target_quote_id）映射至关联报价/询价；
   - L3_UNIQUE_ACTIVE：当前会话仅有唯一活跃询价或刚发布的唯一私域行情；
   - L4_PRICE_ANCHOR：句中价格或 2/3/4 位尾数简写唯一落在某只活跃债券锚点 ±20bp 内（若显式价格偏离所有活跃债券锚点 >25bp 且无改价词，则标记 UNRESOLVED + UNMATCHED_PRICE_ANCHOR）；
   - L5_TEMPORAL_FOCUS：紧邻上一轮焦点询价/行情（如"给我吧"、"估值+3"、"可以2000"、"明天+0"、"中诚信托汇鑫63号"）。
2. 报价与询价 ID 体系：
   - 私域行情报价 ID：`sq-XXXX`（`quote_results`），同券同发送方新盘口自动版本递增或标记 superseded；
   - 会话询价议价 ID：`si-XXXX`（`current_results` / `final_results`），绑定 `related_quote_ids`，记录我方方向/价/量、对手对峙价/量、已成交量与剩余量；
   - 报价修改记录 ID：`sam-XXXX`（`amendment_results`），输出字段级 `old_value -> new_value` 与 `delta`；
   - 成交明细记录 ID：`sd-XXXX`（`deal_results`），按成交编号维护本笔实际量。成交即关闭关联询价，不派生可继续成交的余额。
"""
from __future__ import annotations

import copy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import re
import unicodedata

if 'parse_amount_expression' not in globals():
    from huaxia.amount_expression import (
        AMOUNT_CN_PATTERN, AMOUNT_NUMBER_PATTERN, AMOUNT_UNIT_PATTERN,
        amount_expression_spans, chinese_amount_view, parse_amount_expression,
    )

if 'pack_workflow_object' not in globals():
    from huaxia.bond_identity import bond_name_conflict, bond_name_parts
    from huaxia.workflow_wire import pack_workflow_object, restore_workflow_object

if 'message_scope' not in globals():
    from huaxia.message_scope import message_scope, original_business_span, scope_reply, withdrawn_receipt_body

if 'conversation_commit' not in globals():
    from huaxia.utterance import _TICKET_ALLOCATION_LINE, _TICKET_ALLOCATION_HEADING, _TICKET_NON_ACCOUNT
    from huaxia.conversation_state import (
        conversation_commit, conversation_fingerprint, conversation_reference_issue,
        conversation_plan, conversation_part, conversation_finish_units,
    )
if 'spot_edit_program' not in globals():
    from huaxia.spot_turn import _PRODUCT_CHANGE_RE, spot_edit_program, spot_product_owner, spot_sized_action

if 'classify_institution_tier' not in globals():
    from huaxia.identity import (
        DEFAULT_OWN_IDENTITY_PROFILE,
        _as_profile,
        _strip_external_lookalikes,
        classify_institution_tier,
        extract_identity_profile,
        has_explicit_own_institution_evidence,
        is_own_bot_name,
        is_own_bot_uin,
        is_own_trader_name,
        is_own_trader_uin,
        resolve_sender_party,
    )

try:
    import contextvars
    RULE_HINTS = contextvars.ContextVar('RULE_HINTS', default=None)
    SEGMENT_SINK = contextvars.ContextVar('SEGMENT_SINK', default=None)
except Exception:
    RULE_HINTS = None
    SEGMENT_SINK = None

# Dify Code 节点内联模式下这些符号已在前面的 spot_bond_parser 段落里定义：不再尝试 import huaxia.*（沙箱禁止）。
_SPOT_PARSER_SYMBOLS = (
    'BOND_CODE_FULL_RE',
    'BOND_NAME_NO_YEAR_PAT',
    'BOND_NAME_QUOTE_RE',
    'BOND_STRUCTURED_NAME_PAT',
    'PRICE_CHOICE_PAT',
    '_bond_name_matches',
    '_instrument_spans',
    '_bond_name_extension',
    'EXPLICIT_INTEGER_YIELD_RE',
    'SETTLEMENT_DATE_TOKEN_RE',
    'SETTLEMENT_TOKEN_RE',
    'TENOR_TOKEN_RE',
    '_mask_quote_metadata',
    '_parse_single_quote_segment',
    '_put_market_prices',
    '_PRICE_RISK_TEXT',
    '_TICKET_AGREEMENT',
    '_TICKET_PARTY_LABEL',
    '_TICKET_TRANSFER',
    '_TRANSFER_ACCOUNT_LABEL',
    '_parse_beijing_date',
    '_resolve_transfer_label_roles',
    '_ticket_has_code',
    '_ticket_party',
    '_ticket_party_matches',
    'classify_bond_category',
    'classify_settlement_form',
    'enrich_delivery_date_fields',
    'extract_price_form_token',
    'format_deal_price_display',
    'infer_market',
    'is_non_spot_message',
    'norm_spot_text',
    'parse_deal_tickets',
    'parse_market_quotes',
    'parse_single_volume',
    'parse_volume_expr',
    'resolve_delivery_date',
    'resolve_integer_yield',
    'resolve_shorthand_yield',
    'round_half_up_2',
    'split_code_market',
    'strip_broker_decor',
    'strip_placeholder_noise',
    'PLACEHOLDER_NOISE_RE',
)
if not all(_n in globals() for _n in _SPOT_PARSER_SYMBOLS):
    try:
        from huaxia.spot_bond_parser import (
            BOND_CODE_FULL_RE,
            BOND_NAME_NO_YEAR_PAT,
            BOND_NAME_QUOTE_RE,
            BOND_STRUCTURED_NAME_PAT,
            PRICE_CHOICE_PAT,
            _bond_name_matches,
            _instrument_spans,
            _bond_name_extension,
            EXPLICIT_INTEGER_YIELD_RE,
            SETTLEMENT_DATE_TOKEN_RE,
            SETTLEMENT_TOKEN_RE,
            TENOR_TOKEN_RE,
            _mask_quote_metadata,
            _parse_single_quote_segment,
            _put_market_prices,
            _PRICE_RISK_TEXT,
            _TICKET_AGREEMENT,
            _TICKET_PARTY_LABEL,
            _TICKET_TRANSFER,
            _TRANSFER_ACCOUNT_LABEL,
            _parse_beijing_date,
            _resolve_transfer_label_roles,
            _ticket_has_code,
            _ticket_party,
            _ticket_party_matches,
            classify_bond_category,
            classify_settlement_form,
            enrich_delivery_date_fields,
            extract_price_form_token,
            format_deal_price_display,
            infer_market,
            is_non_spot_message,
            norm_spot_text,
            parse_deal_tickets,
            parse_market_quotes,
            parse_single_volume,
            parse_volume_expr,
            resolve_delivery_date,
            resolve_integer_yield,
            resolve_shorthand_yield,
            round_half_up_2,
            split_code_market,
            strip_broker_decor,
            strip_placeholder_noise,
            PLACEHOLDER_NOISE_RE,
        )
    except ImportError:
        # Dify Code 节点内联模式下上述符号已在全局作用域
        pass


BANK_SHORT_ALIASES = {
    '农行': '农业银行',
    '农业银行': '农行',
    '工行': '工商银行',
    '工商银行': '工行',
    '建行': '建设银行',
    '建设银行': '建行',
    '中行': '中国银行',
    '中国银行': '中行',
    '交行': '交通银行',
    '交通银行': '交行',
    '招行': '招商银行',
    '招商银行': '招行',
    '邮储': '邮储银行',
    '兴业': '兴业银行',
    '平安': '平安银行',
    '光大': '光大银行',
    '民生': '民生银行',
    '浦发': '浦发银行',
    '中信': '中信银行',
    '华夏': '华夏银行',
    '浙商': '浙商银行',
    '广发': '广发银行',
}

GENERIC_BOND_STEMS = {
    '银行', '永续', '永续债', '二级', '二级债', '二级资本', '二级资本债', '资本债',
    '城投', '国资', '国投', '控股', '投资', '集团', '国际', '发展', '建设', '建投',
    '交通', '交投', '高新', '金控', '实业', '能源', '水务', '环境', '科技', '科创债',
    '公募', '私募', '行权', '到期', '中国',
}

ACK_ONLY_RE = re.compile(
    r'^(?:收到|嗯+|哦+|哈+|问|去问|我问问|我继续问|我看看|我看|我看看量|'
    r'稍等|等下|等我确认下哦?|谢谢|多谢|辛苦|不客气|早+|1{1,6}|ttl|~+|～+|hao|来了|我看一下|你看看|你问问|先安全一个|更新|应该是)\s*[!！。.~～，,]*$',
    re.I,
)

_APPROVAL_CONDITION = (
    r'(?:只要|等(?:待|到)?|待|须|需(?:要)?|经|仅在|得先|先等)'
    r'[^，,。；;\n]{0,18}?(?:审批|批准|批复|通过|同意|许可|签字|授权|点头|确认后|确认再)'
    r'|(?:审批|批准|同意|许可|签字|授权)(?:通过|下来|完成)?(?:以?后|了?再|了?才)'
)
CONDITIONAL_RE = re.compile(
    r'(?P<hypothesis>如果|要是|万一|假如|假设|倘若|若是|(?<![\u4e00-\u9fff])若|若(?=\s*\d)'
    r'|前提(?:是)?|除非|' + _APPROVAL_CONDITION +
    r'|(?<![这那每单两三四五六七八九十几\d])只要(?='
    r'[^，,。；;\n]{1,20}[，,；;]\s*(?:(?:那\s*)?(?:我们?|你们?|咱们?|您)?\s*(?:也|再|直接|还是|全部?)?(?:就|才|便|都)'
    r'|直接|可以|好的?|行(?!权|情|业|内)|没问题|全部?|(?i:ok+|done|tkn|taken|gvn|given)|成交|成了|点|要|拿|收(?!益|盘|藏|货|款)|给|撤|改)'
    r'|[^，,。；;\n]{1,15}(?:就|才|便(?!宜)))'
    r'|看[^\n，,。；;！!]{0,12}(?:再定|决定|情况)'
    r'|实在不行'
    r'|(?:看着不对|不对|不给改(?:价)?|改不了|不能改(?:价)?|不给谈|谈不了|谈不下来|不让谈|不行|不成|不可以|不够|不出|不卖|收不到|拿不到|谈不到)'
    r'(?:(?:的话)(?:\s*[,，；;]?[\u4e00-\u9fff \t\d.%]{0,12}?就|\s*[,，；;]|\s+(?=[\u4e00-\u9fff\d]))'
    r'|\s*[,，；;]?[\u4e00-\u9fff \t\d.%]{0,12}?就'
    r'|(?<!就)\s*(?:直接)?点(?:了|吧|了?吧))'
    r'|(?:看着不对|不给改(?:价)?|改不了|不能改(?:价)?|不给谈|谈不了|谈不下来|不让谈)(?=\s*[,，；;])'
    r'|(?<![\d.])(?<![可还])不行(?=\s*[,，；;]\s*(?:那\s*)?(?:\d+(?:\.\d+)?\s*(?:万|亿|k|w)?\s*)?(?:点|拿|要|成交|done|tkn|gvn)))'
)
_REFUSED_TERMS_RE = re.compile(
    r'(?<![要拿收买卖出做])不(?:要|收|买|卖|出|拿|做|接受|考虑|行|可以)(?![不吗么])'
    r'|(?:不能|无法|没法)(?:接受|收|拿|买|卖|出|做)|(?:接受|收|拿|出|买|卖|做)不了|别动|算了'
)
CONFIRM_NEGATION_GUARD_RE = re.compile(
    r'(?:不|没|别|未|非|无法|不能|不可|拿不了|点不了|给不了|出不了|收不了|要不了|做不了|成交不了|不在库)'
    r'|[?？]|(?:吗|么)\s*$|能不能|可不可以|行不行'
)
HOLD_FIRM_RE = re.compile(
    r'(?:真)?不动了|(?:ofr|bid|价格|那边)坚持了|最低了|最高了|退不了|让不了',
    re.I,
)
TRIAL_PRICE_RE = re.compile(
    r'(?:^|\s)谈\s*\d|试试|试着|帮(?:我|你)?问|先挂|不急',
    re.I,
)
OUR_TAKE_BID_CONFIRM_RE = re.compile(
    r'^(?:给我[吧了呀ba~～]*|给偶[吧了呀~～]*|这个要[了]?|这只要[了]?|都要[了]?|也给我[吧了呀~～]*|'
    r'要了|收了|要|拿|拿了|拿吧|拿下|点|点吧|点了吧?|点点|点一下|那我点|好的?[,，\s]*点吧?|tkn[了呀吧~～]*|taken)$',
    re.I,
)
OUR_HIT_OFR_CONFIRM_RE = re.compile(
    r'^(?:(?:好[的滴吧]?[,，\s]*)?(?:给你[吧了呀~～]*|出给你[吧了~～]*|卖给你[吧了~～]*|gvn[了呀吧~～]*|given))$',
    re.I,
)
COUNTER_TKN_CONFIRM_RE = re.compile(
    r'^(?:tkn[了呀吧~～]*|taken|给我[吧了呀ba~～]*|给偶[吧了呀~～]*)$',
    re.I,
)
COUNTER_GVN_CONFIRM_RE = re.compile(
    r'^(?:(?:好[的滴吧]?[,，\s]*)?(?:给你[吧了呀~～]*|出给你[吧了~～]*|卖给你[吧了~～]*|gvn[了呀吧~～]*|given))$',
    re.I,
)
COUNTER_EXEC_CONFIRM_RE = re.compile(
    r'^(?:点|点吧|点了吧|点了|来吧|收了|要了|拿了|点吧银行的)$',
    re.I,
)
CONTEXTUAL_AGREE_CONFIRM_RE = re.compile(
    r'^(?:可以|好|好的|好滴|好嘞|好呀|好吧|行|行的|行吧|没问题|ok+|okk+|也行|hao(?:de|d|le|da|ba|ya)?|ok(?:de|la|ay|a)?|ouke|xing(?:de|ba)?|keyi(?:de)?|shoudao|meiwenti|enen)$',
    re.I,
)
_SPOT_SIZE_ITEM = rf'(?:{AMOUNT_CN_PATTERN}|{AMOUNT_NUMBER_PATTERN}(?:\s*{AMOUNT_UNIT_PATTERN})?)'
_SPOT_SIZE_EXPR = rf'{_SPOT_SIZE_ITEM}(?:(?:\s*\+)+\s*{_SPOT_SIZE_ITEM})*'
_ASK_OFR_PRICE = re.compile(r'询\s*(?:ofr|offer)(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', re.I)
_ASK_BID_PRICE = re.compile(r'询\s*bid(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', re.I)
ORAL_DONE_RE = re.compile(
    r'^(?:好的?[,，\s]*)?(?:'
    r'(?:done|成交|成了)(?:\s*(?:all|ttl))?|(?:all|ttl)\s+done'
    rf'|(?:先\s*)?({_SPOT_SIZE_EXPR})\s*(?:先\s*)?(?:done|成交)'
    rf'|(?:done|成交)\s*({_SPOT_SIZE_EXPR})'
    r')\s*[!！。.~～]*$',
    re.I,
)
BROKER_HIT_RE = re.compile(
    r'^[我窝]点\s*(\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|\d{3,6})\s*[吧了呀~～!！。]*$',
    re.I,
)
MATCH_BID_RE = OUR_TAKE_BID_CONFIRM_RE
MATCH_OFR_RE = OUR_HIT_OFR_CONFIRM_RE
MARKET_TRADE_REF_RE = re.compile(
    r'(?:市场|最新|昨日|今日|前笔|上笔|上次|二级|中介|经纪商|外围|同业|早盘|尾盘|上午|下午|刚|刚才|目前|近期|最近)\s*(?:有\s*)?成交'
    r'|成交\s*(?:价|位置|水平|附近|区间|在|于|到)'
    r'|(?:有|见|出过|看过)(?:一笔|几笔|\s)*\d*(?:\.\d+)?%?\s*成交'
    r'|\d+\.\d+%?\s*成交(?:了|过|价)?'
    r'|\d{1,2}:\d{2}\s*有.*成交'
    r'|\d+\.\d+%?\s*成交\s*[,，;；]?\s*(?:你|您|我|现在|目前)?\s*(?:bid|ofr|offer|出|收)'
    r'|(?<![0-9A-Za-z])成交\s*(?:[:：]\s*)?\d+\.\d+\s*%?(?!\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万))'
    r'|(?:没|未|不|还没|尚未|能否|能不能|有没有|有无|是否)[^\n,，。；;]{0,6}成交'
    r'|成交[^\n,，。；;]{0,6}(?:吗|么|\?|？)',
    re.I,
)
BATCH_TAKE_RE = re.compile(
    r'(?:'
    r'(?:^|[\s,，])(?:两只|两个|俩|三只|三个)\s*(?:也)?都\s*(?:可以)?\s*(?:收了?|要了?|拿了?|点一下|点了|点吧|点|给我[吧了呀ba~～]*)'
    r'|'
    r'(?:这\s*(?:几只|几个|三只|三个|两只|两个|俩|些|批)|全部)\s*(?:都|也|也都|可以|都可以)?\s*(?:收了|要了|收|要|拿了|拿|点一下|点了|点吧|点|给我[吧了呀ba~～]*)'
    r'|(?:^|[\s,，])都\s*(?:可以|也)?\s*(?:收了|要了|拿了|点一下|点了|点吧|点|给我[吧了呀ba~～]*)'
    r')',
    re.I,
)
DONE_ONLY_RE = ORAL_DONE_RE
_REF_SIZE = r'(?:' + AMOUNT_CN_PATTERN + r'|\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|\d{3,6}(?![\d.]))'
_REF_PRICE_PREFIX = r'(?:(?:收益率|价格?|位置|水平|附近|在|于|到)\s*(?:[:：]\s*)?|[:：]\s*)'
_REF_PRICE = rf'{_REF_PRICE_PREFIX}?(\d+\.\d+)(?![\d.]|\s*(?:kw|k|e|w|万|亿))%?'
_REF_AMOUNT = rf'(?:(?:成交量|数量|金额|量)\s*(?:[:：]\s*)?)?{_REF_SIZE}'
_TRADE_REFERENCE = re.compile(
    rf'(?:成交(?:了|过)?\s*(?:{_REF_AMOUNT}[\s,，/]+)?{_REF_PRICE}'
    rf'|(?<![\d.]){_REF_PRICE}\s*成交(?:了|过|价)?)'
    rf'(?P<size>[\s,，/]*{_REF_AMOUNT})?',
    re.I,
)


_PRICED_DEAL = re.compile(r'(?<![\d.])(?P<price>\d{1,2}\.\d+)\s*%?\s*成交(?:了)?[。!！\s]*$')
_AT_TRADE_OFFER = re.compile(
    rf'(?<![\d.])(?P<price>\d{{1,2}}\.\d+)\s*%?\s*成交价\s*出\s*(?P<amount>{_REF_SIZE})(?![\d.])', re.I
)


def _mask_market_trades(text: str, prices: list[float]) -> str:
    """只遮蔽参考成交的数字与修饰语，保留同句明确报价及原始字符位置。"""
    if '成交' not in text:
        return text
    done = ORAL_DONE_RE.fullmatch(_strip_confirm_decor(text))
    if done and (done[1] or done[2]) and parse_volume_expr(done[1] or done[2])[0] is not None:
        return text

    def remove(m: re.Match) -> str:
        # 以成交价明确报出一笔量，是可执行的新报价。另一侧有自己的价则独立解析。
        tail = text[m.end():]
        size = m['size'] or ''
        if re.match(rf'\s*[,，]?\s*(?:出|收|卖|买|给你|给我|要)\s*{_REF_SIZE}', tail, re.I):
            return m[0][:len(m[0]) - len(size)] + ' ' * len(size)
        value = float(m[1] or m[2])
        if 0.3 <= value <= 15:
            prices.append(value)
        if size and re.match(r'\s*(?:bid|ofr|offer|出|收|买|卖)\s*\d+\.\d+', tail, re.I):
            # 逗号后的量属于后面另有明确方向和价格的报价。
            return ' ' * (len(m[0]) - len(size)) + size
        return ' ' * len(m[0])

    return _TRADE_REFERENCE.sub(remove, text)


def _priced_deal_statement(text: str, state: dict) -> tuple[dict | None, str]:
    """只把独立的明价成交分句作为成交。市场来源、时间戳、否定和报价动作都不能充当券名。"""
    if '成交' not in text:
        return None, text
    header, sep, tail = text.rpartition('\n')
    clause, *remaining = re.split(r'[,，;；]', strip_broker_decor(tail), maxsplit=1)
    rest = remaining[0] if remaining else ''
    match = _PRICED_DEAL.search(clause)
    if not match or not 0.3 <= float(match['price']) <= 15:
        return None, text
    prefix = clause[:match.start()].strip()
    if rest and not re.match(r'\s*(?:你|您|我)\s*(?:bid|ofr|offer)\s*[:：]?\s*\d', rest, re.I):
        return None, text
    code = market = name = None
    if prefix:
        if re.search(r'市场|最新|成交|今天|昨日|前笔|上笔|早盘|二级市场|参考|[?？:：]|不|没|如果', prefix):
            return None, text
        code, market, name, spans = _extract_new_bond_from_line(prefix)
        anchors, found = _match_explicit_bonds_in_text(state, prefix)
        if len(anchors) == 1 and not code:
            code, market, name = (anchors[0].get(k) for k in ('bond_code', 'market', 'bond_name'))
        leftover = list(prefix)
        for start, end in spans + found:
            leftover[start:end] = ' ' * (end - start)
        if not (code or name) or ''.join(leftover).strip(' ()（）'):
            return None, text
    elif header:
        # 券名单独占一行时，不能把明示价挂到会话中另一张恰好未结的询价。
        heads = [line.strip() for line in header.splitlines() if line.strip()]
        mentioned = {}
        for line in heads:
            c, m, n, _ = _extract_new_bond_from_line(line)
            if c or n:
                mentioned[_bond_key(c, n)] = (c, m, n)
            else:
                for anchor in _match_explicit_bonds_in_text(state, line)[0]:
                    mentioned[anchor['bond_key']] = (anchor.get('bond_code'), anchor.get('market'), anchor.get('bond_name'))
        if len(mentioned) == 1:
            code, market, name = next(iter(mentioned.values()))
            if len(heads) == 1 and _bond_only_keys(state, heads[0]):
                header = ''
        elif len(mentioned) > 1:
            return {'yield_pct': float(match['price']), 'price_form': '收益率', 'multiple_bonds': True}, header
    return {
        'yield_pct': float(match['price']), 'price_form': '收益率',
        'bond_code': code, 'market': market, 'bond_name': name,
    }, (header + sep + rest).strip()


def _trade_clause_gate(text: str) -> tuple[str, str | None]:
    """先判断成交表述是否成立，再交给成交和报价两条路径。换行不能截断否定、条件或市场来源。"""
    if '成交' not in text:
        return text, None
    header, _, last = text.rpartition('\n')
    if '成交' not in last:
        return text, None
    previous = header.rstrip().rsplit('\n', 1)[-1].strip()
    # 明确的前一段盘口独立生效。普通修饰语则属于本句。
    board = bool(re.search(r'/|中债|中证|估值|票面|评级', previous))
    clause = last if board else previous + ' ' + last
    if re.search(r'不|未|没|别|暂缓|取消|拒绝|有无|能否|是否|吗|么|[?？]', clause) or CONDITIONAL_RE.search(clause):
        # 独立报价后只否定成交，保留明示价格。裸价、参考价和条件报价均不能独立生效。
        split = re.fullmatch(
            r'([^，,。；;]+)[，,。；;]\s*(?:(?:但|只是|先|暂时?|还|尚|目前|这笔|这个|我们?)\s*){0,5}'
            r'(?:不|没|没有|别|未|不能|不要|不算|不是|暂缓|未确认)\s*成交[了哈哦呀吧。!！\s]*', last,
        )
        if split and (not previous or board):
            offer = split[1].strip()
            if (re.search(r'(?<![A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])|报价|报\s*\d', offer, re.I)
                    and re.search(r'\d+(?:\.\d+|%)', offer)
                    and not re.search(r'成交|参考|估值|市场|请|问|不|没|未|别|撤|取消|[?？]|吗|么|done|tkn|gvn', offer, re.I)
                    and not CONDITIONAL_RE.search(offer)):
                return (header + '\n' + offer).strip(), 'NEGATION'
        return (header if board else ''), 'NEGATION'
    if not board and re.search(r'市场|最新|上笔|前笔|昨日|早盘|参考', previous) and _PRICED_DEAL.fullmatch(last.strip()):
        return '', 'MARKET_TRADE_REFERENCE'
    if re.search(r'成交价\s*出', last):
        sale = _AT_TRADE_OFFER.search(last)
        if (not sale or not 0.3 <= float(sale['price']) <= 15
                or not parse_single_volume(sale['amount'])
                or re.match(r'\s*(?:[-－~～—–至到或/+]|\d|[a-z])', last[sale.end():], re.I)):
            return (header if board else ''), 'INVALID_OFFER_TERMS'
    return text, None


ACCOUNT_KEYWORDS_RE = re.compile(
    r'(?:西藏信托|外贸信托|中诚信托|中信信托|华润信托|百瑞信托|粤财信托|建信信托|交银国信|'
    r'西藏|外贸|中诚|中信|诺德|东兴|耀世|汇鑫|信诺|瑞诚|班公|配置|稳健|如意宝|聚鑫|丰兴)'
    r'[\u4e00-\u9fffA-Za-z0-9\-（）()]{0,18}?(?:\d+\s*号|\d{1,4})'
)


def _standalone_product(text: str) -> str | None:
    """只认一条独立的完整产品名。号后分开的经办人或无标签尾注不属于户名。"""
    line = norm_spot_text(text).strip(' \t,。;!~')
    if not line or len(line) > 100 or '\n' in line or len(re.findall(r'\d+\s*号', line)) != 1:
        return None
    line = re.sub(r'^(?:(?:我方|本方)?(?:产品(?:名称|名)?|账户(?:名称)?|户名)\s*[:：]\s*|放在|放|用|走)', '', line)
    if re.search(
        r'对方|对手|买方|卖方|买入|卖出|不要|不用|不是|不对|不行|没法|不能|如果|要是|(?:不|没)改|'
        r'剩余|剩下|余量|余下|其余|其他|其它|分别|分给|各自|全部|上限|取消|撤回|更正|修改|'
        r'换成|改成|改为|约定|席位|编号|交易号|指令|代码|合同|清算|报价|'
        r'电话|联系人|(?:QT|Z)\s*\d+|[?？]|[0-9]\s*(?:月|日|万|亿)', line, re.I,
    ):
        return None
    product = re.fullmatch(
        r'(?P<name>[\u4e00-\u9fffA-Za-z][\u4e00-\u9fffA-Za-z0-9 ·_.\-()]{1,48}?'
        r'\d{1,6}\s*号(?:\)|\s*\([^()]{1,20}\))?)'
        r'(?:[ \t]+(?P<note>[\u4e00-\u9fff]{2,4}))?', line,
    )
    if not product:
        return None
    name = product['name'].strip()
    if (name.count('(') != name.count(')') or len(re.findall(r'[\u4e00-\u9fff]', name)) < 3
            or re.search(r'不|没|暂缓|作废|算了|能否|能不能', line)
            or re.search(r'[\d.]{7,}\s*号|MTN|PPN|SCP|(?:收|出|买|卖)\s*\d+号', name, re.I)):
        return None
    if ' ' in name and not re.search(r'信托|基金|理财|证券|资管|资产管理|组合|计划|专户', name):
        return None
    # 归一化只用于认边界，户名保留发送者使用的括号和内部分隔符。
    original = str(text or '')
    normalized = norm_spot_text(original)
    start = normalized.find(name)
    if start >= 0 and len(normalized) == len(original):
        return original[start:start + len(name)]
    return name


def _named_bond_codes(text: str, name: str) -> set[tuple[str, str | None]]:
    """按券名绑定相邻括号码，不从其他行的席位、约定号或长账号截取数字。"""
    if not name:
        return set()
    pattern = (r'(?<![0-9A-Za-z.])' + re.escape(norm_spot_text(name).strip())
               + r'[ \t]*\([ \t]*(\d{6,9})(?:\.(IB|SH|SZ|BJ))?[ \t]*\)')
    return {(m[1], m[2].upper() if m[2] else None)
            for m in re.finditer(pattern, norm_spot_text(text), re.I)}


def _ambiguous_name_in_message(message, inq):
    """原询价只有简称时，两档同名代码不能按行序抢占它原有的价量。"""
    fields = inq.get('fields') or {}
    if fields.get('bond_code') or not fields.get('bond_name'):
        return False
    raw = message.get('raw_text') or ''
    if raw.count('(') + raw.count('（') < 2:
        return False
    identities = _named_bond_codes(raw, fields['bond_name'])
    market = fields.get('market')
    if market:
        identities = {(digits, mkt or market) for digits, mkt in identities if not mkt or mkt == market}
    return len(identities) > 1


# 单句询价中的债券简称（全新、尚未进入 bond_anchors 的券）
NEW_BOND_NAME_RE = re.compile(
    r'(?!' + PRICE_CHOICE_PAT + r')'
    # 连写的收益率尾数、买卖动作和数量须留给价量解析，不能当作年份、发行人和期次。
    rf'(?!\d{{2}}(?:给[你我]?|出|卖出?|收|买入?|拿|来|要|点|(?i:bid|ofr|offer))(?=[1-9])(?i:{_REF_SIZE})(?![0-9A-Za-z.]))'
    r'(?:' + BOND_STRUCTURED_NAME_PAT +
    # 未报期次的简称也可紧接独立方向和价量，括号中的券码已由上一步等长遮罩。
    r'|(?<![0-9A-Za-z.])\d{2}[\u4e00-\u9fff]{2,6}'
    r'(?=(?:\s*\(\s*\))?\s+(?:(?i:ofr|offer|bid)|卖出|买入|出|收|卖|买)\s*[:：]?\s*(?:行权|到期|净价|全价|收益率)?\s*\d)'
    r'|(?<![0-9A-Za-z.])2[0-6](?![0-9])[\u4e00-\u9fffA-Za-z]{2,14}?'
    r'(?:(?:MTN|PPN|SCP|CP|CD|GN|TLAC非资本债|二级资本债|二级|永续债|永续|债)\d{0,4}[A-Z]{0,2}|[KYDFCGV]\d{1,3}|\d{2}[A-Z]?)'
    r'(?:\([^()\s]{1,8}\))?'
    r'|(?<![0-9A-Za-z.])2[0-6][\u4e00-\u9fff]{2,6}(?=\s*[（(]\s*\d{6,9}(?:\.(?:SH|SZ|IB|BJ))?\s*[)）]|\s*[（(]?\s*$|(?:\s*\(\s*\))?\s+\d)'
    # 「年份 + 发行人简称 + 1~2 位期次」的短简称，如 "23国开1"、"24农发3"（期次后不得紧跟数字/小数点）
    r'|(?<![0-9A-Za-z.])2[0-6][\u4e00-\u9fff]{2,6}\d{1,2}[A-Z]?(?![0-9A-Za-z.%])'
    r'|[\u4e00-\u9fff]{2,6}(?:KV|KY|YK|优|\d{2}优)\d{0,3}'
    r'|G[A-Z]?\d{0,2}[\u4e00-\u9fffA-Za-z0-9]{2,10}'
    r'|新建元\d+[A-Z]?)'
)
NEW_BOND_NAME_STOPWORDS = (
    '中债', '中证', '票面', '估值', '明天', '今天', '机器人', '还有', '点', '来',
    '给我', '给你', '可以', '以内', '继续', '我要', '要了', '收了', '出给',
)

SPOT_INTENT_LABELS_CN = {
    'BOND_INFO': '券信息',
    'BOND_NAME_COMPLETED': '补全券名',
    'NEW_INQUIRY': '新建询价',
    'FUZZY_INQUIRY': '模糊询价',
    'NEW_QUOTE': '新增报价',
    'COUNTER_QUOTE': '对手对峙报价',
    'MODIFY': '修改报价',
    'SUPPLEMENT': '补充账户/交割要素',
    'MATCH_CONFIRM': '意向拍板确认',
    'DEAL_REPORT': '正式成交回执',
    'PARTIAL_PROPOSAL': '部分承接待确认',
    'DEAL_AMEND': '修改成交',
    'CANCEL': '撤单作废',
    'ACK': '收到确认',
    'CHAT': '日常沟通',
    'DUPLICATE_IGNORED': '重复消息跳过',
    'IGNORE_NON_SPOT': '非现券语料跳过',
}

FUZZY_CATEGORY_ALIASES = (
    ('二级资本债', '二永'),
    ('二级债', '二永'),
    ('永续债', '二永'),
    ('二永', '二永'),
    ('永续', '二永'),
    ('二级', '二永'),
    ('同业存单', 'CD'),
    ('存单', 'CD'),
    ('CD', 'CD'),
    ('城投债', '城投'),
    ('城投', '城投'),
    ('中票', 'MTN'),
    ('MTN', 'MTN'),
    ('超短融', 'SCP'),
    ('短融', 'SCP'),
    ('SCP', 'SCP'),
    ('定向工具', 'PPN'),
    ('私募债', 'PPN'),
    ('PPN', 'PPN'),
    ('科创债', '科创'),
    ('科创', '科创'),
    ('利率债', '利率'),
    ('政金债', '利率'),
    ('国债', '利率'),
    ('商金债', '商金'),
    ('商金', '商金'),
    ('信用债', 'CREDIT'),
)


# === 填槽前的确定性门闩：疑问/试探句、在位数字、未知数字碎片、多券孤立尾数 ===
# 疑问/试探标记：问号、吗、句末么、能不能、可不可以、行不行、谈谈、心理价、「看看能/行/可…」。
# 单独的「我看看 1.85」是对手给出的价格（bad case R196），不按疑问处理。
QUESTION_MARKER_RE = re.compile(
    r'[?？]|吗|能不能|可不可以|行不行|谈谈|心理价|看看(?:能|行|可|有没有|是否)|么\s*$'
)
# 我方「询出/询量」类问句本身就是询价表达（"2.26出吗"、"27有出吗"、"98还有吗"、"41还有戏吗"、"有ofr吗"），不按疑问句阻断。
AVAILABILITY_ASK_RE = re.compile(
    r'(?:有|还有|能|可以)?出吗|还有(?:量|戏)?吗|有\s*(?:ofr|offer)\s*吗|有什么\s*(?:ofr|offer)',
    re.I,
)
_PRICED_AVAILABILITY = re.compile(
    r'(?:这个|这只|这笔)?\s*(?P<rate>\d{2,4}|\d{1,2}\.\d+)%?\s*'
    r'(?:还\s*)?有\s*(?:没有\s*(?:量|券)?[吗么嘛]?|(?:量|券)?[吗么嘛])\s*[?？!！。~～]*'
)
_CLAUSE_SEP_RE = re.compile(r'(\s{2,}|[，,。；;！!~～]+|(?<=[?？])(?=[^?？]))')
_BARE_TRIM_RE = re.compile(r'[\s~～!！。，,;；、]+')
_DIRECTION_HEAD_RE = re.compile(r'(?:ofr|offer|bid|出|收)', re.I)
_CN_NUM_RESIDUAL_RE = re.compile(r'[一二两三四五六七八九十百千]+(?:万|亿|千|百|十|k|w|e)?', re.I)
_ACTION_RESIDUAL_RE = re.compile(
    r'(?<![A-Za-z])(?:bid|ofr|offer|done)(?![A-Za-z])|交割|后天|明天|那就(?:这样|按这个)|按这个来|成交|放(?:在)?.*号',
    re.I,
)


def _norm_bond_name_key(name: str | None) -> str:
    return re.sub(r'\s+|\([^()]*\)|BC$', '', str(name or '')).upper()


def _inquiry_matches_bond(inq_or_quote: dict | None, code: str | None, name: str | None, market=None) -> bool:
    """R4: CODE/NAME 双键匹配，解决同名无码询价被带码行情错过的问题。"""
    if not isinstance(inq_or_quote, dict):
        return False
    f = inq_or_quote.get('fields') or {}
    if market and f.get('market') and f['market'] != market:
        return False
    c1 = split_code_market(str(f['bond_code']))[0] if f.get('bond_code') else None
    c2 = split_code_market(str(code))[0] if code else None
    if c1 and c2:
        return c1 == c2
    n1, n2 = _norm_bond_name_key(f.get('bond_name')), _norm_bond_name_key(name)
    return bool(n1 and n2 and n1 == n2)


def _matches_anchor(inq: dict | None, anc: dict | None) -> bool:
    if not inq or not anc:
        return False
    return _inquiry_matches_bond(inq, anc.get('bond_code'), anc.get('bond_name'), anc.get('market'))


def _is_trial_price(line: str) -> bool:
    return bool(TRIAL_PRICE_RE.search(line or ''))


class _SegRecorder:
    def __init__(self, segment_id: str, text: str, span: tuple[int, int] | None, synthetic: bool = False) -> None:
        self.segment_id = segment_id
        self.text = text
        self.span = list(span) if span is not None else None
        self.synthetic = synthetic
        self.gate_reason: str | None = None
        self.ambiguous = False
        self.consumed: list[dict] = []
        self.candidate_refs: list[str] = []
        self.target_refs: list[str] = []
        self.speech_act: str | None = None
        self.written_fields: list[str] = []
        self.last_proposer: str | None = None

    def add_consumed(
        self,
        start: int,
        end: int,
        kind: str,
        value=None,
        *,
        field: str | None = None,
        side: str | None = None,
    ) -> None:
        if start < 0 or end <= start or end > len(self.text):
            return
        self.consumed.append({
            'start': int(start),
            'end': int(end),
            'kind': kind,
            'value': self.text[start:end] if value is None else value,
            'field': field,
            'side': side,
        })


class _ReportCtx:
    """规则层埋点收集器（不传 segment_sink 时完全不实例化，零运行时开销）。"""

    def __init__(self, sink: list, mid: str, message: dict) -> None:
        self.sink = sink
        self.mid = mid
        self.text_basis = norm_spot_text(str(message.get('raw_text') or ''))
        self.run_seq = 1 + sum(
            1 for r in sink if isinstance(r, dict) and r.get('kind') == 'message' and str(r.get('message_id')) == mid
        )
        self.seg_counter = 0
        self.cursor = 0
        self.cur: _SegRecorder | None = None
        self.quote_lines: list[dict] = []
        self.deal_lines: list[dict] = []

    def open_line(self, text: str, *, synthetic: bool = False) -> _SegRecorder:
        if self.cur is not None:
            self.close_line()
        self.seg_counter += 1
        sid = f's{self.seg_counter}'
        span = None
        syn = synthetic
        if not syn and text:
            idx = self.text_basis.find(text, self.cursor)
            if idx < 0:
                idx = self.text_basis.find(text)
            if idx >= 0:
                span = (idx, idx + len(text))
                self.cursor = max(self.cursor, idx + len(text))
            else:
                syn = True
        self.cur = _SegRecorder(sid, text, span, syn)
        return self.cur

    def gate(self, reason: str, *, speech_act: str | None = None) -> None:
        if self.cur is not None:
            self.cur.gate_reason = reason
            if speech_act:
                self.cur.speech_act = speech_act

    def mark_ambiguous(self, cands: list[str]) -> None:
        if self.cur is not None:
            self.cur.ambiguous = True
            self.cur.candidate_refs = list(dict.fromkeys(cands))[:6]

    def close_line(self, force_status: str | None = None) -> None:
        seg = self.cur
        if seg is None:
            return
        self.cur = None
        chars = list(seg.text)
        for c in seg.consumed:
            for i in range(max(0, c['start']), min(len(chars), c['end'])):
                chars[i] = ' '
        residual = ''.join(chars)
        if force_status:
            status = force_status
        elif seg.gate_reason:
            status = 'HARD_GATED'
        elif seg.ambiguous and len(seg.candidate_refs) >= 2:
            status = 'AMBIGUOUS'
        else:
            has_unconsumed_num = bool(re.search(r'\d', residual)) or bool(_CN_NUM_RESIDUAL_RE.search(residual))
            already_acted = bool(
                seg.written_fields
                or seg.speech_act in ('PURE_CONFIRM', 'PARTIAL_CONFIRM', 'SUPPLEMENT_ONLY')
                or (seg.target_refs and seg.speech_act in ('QUOTE_PROPOSE',))
            )
            if has_unconsumed_num:
                status = 'UNRESOLVED'
            elif already_acted:
                status = 'RESOLVED'
            elif _ACTION_RESIDUAL_RE.search(residual) or re.search(r'量|价', residual):
                status = 'UNRESOLVED'
            elif seg.target_refs:
                status = 'RESOLVED'
            else:
                status = 'IGNORED'
        if status == 'UNRESOLVED' and not seg.speech_act:
            seg.speech_act = 'UNKNOWN_ACT'
        if status == 'RESOLVED' and seg.target_refs and not seg.candidate_refs:
            seg.candidate_refs = list(seg.target_refs)
        self.sink.append({
            'kind': 'segment',
            'message_id': self.mid,
            'run_seq': self.run_seq,
            'segment_id': seg.segment_id,
            'text': seg.text,
            'span': seg.span,
            'synthetic': seg.synthetic,
            'status': status,
            'gate_reason': seg.gate_reason,
            'consumed': seg.consumed,
            'candidate_refs': list(dict.fromkeys(seg.candidate_refs))[:6],
            'target_refs': list(dict.fromkeys(seg.target_refs)),
            'speech_act': seg.speech_act,
            'written_fields': list(dict.fromkeys(seg.written_fields)),
            'last_proposer': seg.last_proposer,
        })

    def record_hint_result(self, source_patch_id: str, applied: bool, reason: str) -> None:
        self.sink.append({
            'kind': 'hint_result',
            'message_id': self.mid,
            'run_seq': self.run_seq,
            'source_patch_id': source_patch_id,
            'applied': bool(applied),
            'reason': reason,
        })

    def finish_message(self) -> None:
        if self.cur is not None:
            self.close_line()
        self.sink.append({
            'kind': 'message',
            'message_id': self.mid,
            'run_seq': self.run_seq,
            'text_basis': self.text_basis,
            'quote_lines': list(self.quote_lines),
            'deal_lines': list(self.deal_lines),
        })


def _is_question_clause(clause: str, is_sent: bool) -> bool:
    # 行首的 ?/？ 多为表情/乱码残留（如 "?21中国信达债01 bid5000"），不是疑问
    c = re.sub(r'^[?？]+', '', clause.strip()).strip()
    if re.search(PRICE_CHOICE_PAT, c):
        return True
    if not c or not QUESTION_MARKER_RE.search(c):
        return False
    if is_sent and AVAILABILITY_ASK_RE.search(c):
        return False
    return True


def _strip_question_clauses_with_spans(line: str, is_sent: bool) -> tuple[str, list[str], list[tuple[int, int]], str]:
    """剔除疑问/试探子句，同时返回被剔除子句在原 line 中的精确跨度及等长空白遮罩串。"""
    parts = _CLAUSE_SEP_RE.split(line)
    kept: list[str] = []
    dropped: list[str] = []
    spans: list[tuple[int, int]] = []
    blanked = list(line)
    pos = 0
    for idx in range(0, len(parts), 2):
        seg = parts[idx]
        sep = parts[idx + 1] if idx + 1 < len(parts) and parts[idx + 1] is not None else ''
        seg_start = pos
        seg_end = pos + len(seg)
        pos = seg_end + len(sep)
        if seg.strip() and _is_question_clause(seg, is_sent):
            dropped.append(seg.strip())
            spans.append((seg_start, seg_end))
            for k in range(seg_start, min(len(blanked), pos)):
                blanked[k] = ' '
        else:
            kept.append(seg + sep)
    if not dropped:
        return line, [], [], line
    return ''.join(kept).strip(' \t，,。；;！!~～'), dropped, spans, ''.join(blanked)


def _strip_question_clauses(line: str, is_sent: bool) -> tuple[str, list[str]]:
    """把疑问/试探子句从一行中剔除（子句以 2 个以上空白或中英文标点分隔），返回 (剩余肯定句, 被剔除的疑问子句)。"""
    kept, dropped, _, _ = _strip_question_clauses_with_spans(line, is_sent)
    return kept, dropped


def _strip_conditional_clauses_with_spans(line: str) -> tuple[str, list[str], list[tuple[int, int]], str]:
    """剔除条件预授权子句（如 '不行就点哈'、'你看着不对就拿了吧'），保留同句肯定报价部分（如 '79也行'）。"""
    # 条件、主语和后果可被空格隔开。只留条件之前的独立表述，整段后果一起遮蔽。
    if not CONDITIONAL_RE.search(line):
        return line, [], [], line
    dropped: list[str] = []
    spans: list[tuple[int, int]] = []
    blanked = list(line)
    pos = 0
    for condition in CONDITIONAL_RE.finditer(line):
        if condition.start() < pos:
            continue
        end_mark = re.search(r'[，,。；;！!~～]', line[condition.end():])
        end = condition.end() + end_mark.start() if end_mark else len(line)
        if end < len(line) and line[end] in '，,；;':
            # 假设前件后的第一句承接动作仍受条件约束。独立的另一条明确报价照常解析。
            consequence = re.split(r'[，,。；;！!~～]', line[end + 1:], maxsplit=1)[0]
            if (re.match(r'\s*(?:那\s*)?(?:我们?|你们?|咱们?|您)?\s*(?:也|再|直接|还是)?就', consequence)
                    or (condition.group('hypothesis') and re.search(
                        r'点|要|拿|收(?!益|盘|藏|货|款)|给我|给你|成交|成了|done|tkn|taken|gvn|given|撤|改'
                        r'|好的?|可以|没问题|(?<![A-Za-z])ok+(?![A-Za-z])|(?:^|[\s,，那也就还都再])行(?!权|情|业|内)',
                        consequence, re.I,
                    ))):
                end += 1 + len(consequence)
        pos = end
        start = condition.start()
        # 只有价格、没有独立报价动作的前件，与条件一起保留为未生效的试价。
        prefix = re.search(r'(?:^|(?<=[，,；;]))\s*\d{1,4}(?:\.\d+)?%?\s*$', line[:start])
        if prefix and prefix.start() >= (spans[-1][1] if spans else 0):
            start = prefix.start()
        dropped.append(line[start:end].strip())
        spans.append((start, end))
        blanked[start:end] = ' ' * (end - start)
    masked = ''.join(blanked)
    return masked.strip(' \t，,。；;！!~～'), dropped, spans, masked


def _mask_refused_terms(line: str) -> tuple[str, list[tuple[int, int]]]:
    """只屏蔽明确拒绝的价量分句，后面的独立改价、报价仍可生效。保留原文偏移。"""
    if not _REFUSED_TERMS_RE.search(line) or not re.search(r'\d', line):
        return line, []
    spans = []
    for clause in re.finditer(r'[^，,。；;！!~～]+', line):
        part = clause[0]
        if not _REFUSED_TERMS_RE.search(part) or not re.search(r'\d', part):
            continue
        # 保留明确撤单及拒绝修改指令的既有路由，避免误把「不要改」变成「改」。
        if re.search(r'撤|取消|作废|改|更正|换|(?:不出了|不收了|不要了)\s*$', part):
            continue
        spans.append(clause.span())
    if not spans:
        return line, []
    masked = list(line)
    for start, end in spans:
        masked[start:end] = ' ' * (end - start)
    return ''.join(masked), spans


def _bare_numeric_core(line: str) -> str | None:
    """整句只有数字（允许首尾空白与语气标点）时返回数字串，否则 None。小数不算。"""
    core = _BARE_TRIM_RE.sub('', line or '')
    return core if re.fullmatch(r'\d+', core) else None


def _inquiry_has_deal(state: dict, inq: dict | None) -> bool:
    if not inq:
        return False
    iid = inq.get('inquiry_id')
    return any(
        d.get('inquiry_id') == iid and d.get('status') in ('confirmed', 'matched')
        for d in state.get('deals', [])
    )


def _inquiry_by_id(state: dict, inquiry_id: str | None) -> dict | None:
    if not inquiry_id:
        return None
    for inq in reversed(state.get('inquiries') or []):
        if inq.get('inquiry_id') == inquiry_id and inq.get('status') not in ('cancelled', 'expired'):
            return inq
    return None


def _ledger_inquiry(state, inquiry_id):
    """仅供已定位成交核量。过期询价仍是原成交的父单，不再是当日询价候选。"""
    if not inquiry_id:
        return None
    return next((q for q in reversed(state.get('inquiries') or ())
                 if q['inquiry_id'] == inquiry_id and q.get('status') not in ('cancelled', 'withdrawn')),
                (state.get('booked_inquiries') or {}).get(inquiry_id))


def _restore_booked_inquiry(state, inquiry_id):
    """仅在已确定原成交时恢复归档的核量记录，不恢复过期询价的协商状态。"""
    archived = state.get('booked_inquiries') or {}
    if inquiry_id not in archived:
        return _ledger_inquiry(state, inquiry_id)
    row = archived.pop(inquiry_id)
    state['inquiries'].append(row)
    return row


def _deal_for_inquiry(state: dict, inq: dict | None) -> dict | None:
    """只允许通过唯一的询价关联找到成交。多笔分配须另有明确引用。"""
    if not inq:
        return None
    iid = inq.get('inquiry_id')
    matches = [d for d in _live_deals(state) if iid and d.get('inquiry_id') == iid]
    return matches[0] if len(matches) == 1 else None


def _locked_inquiry_for_bond(state: dict, bkey: str | None) -> dict | None:
    if not bkey or bkey == 'UNKNOWN':
        return None
    for inq in reversed(state.get('inquiries') or []):
        if inq.get('status') in ('cancelled', 'expired'):
            continue
        fields = inq.get('fields') or {}
        if _bond_key(fields.get('bond_code'), fields.get('bond_name')) != bkey:
            continue
        if inq.get('deal_locked') or _inquiry_has_deal(state, inq):
            return inq
    return None


def _num_close(left: object, right: object, tol: float = 1e-6) -> bool:
    if left is None or right is None:
        return False
    try:
        return abs(float(left) - float(right)) <= tol
    except (TypeError, ValueError):
        return False


def _stated_bond_matches_deal(deal_fields: dict, new_code: str | None, new_name: str | None) -> bool:
    """句子没另点一只券，就仍是这笔成交的券。另点了券就必须和成交券一致。"""
    if not new_code and not new_name:
        return True
    return _deal_bond_same(deal_fields, {'bond_code': new_code, 'bond_name': new_name})


def _stated_price_matches_deal(
    deal_fields: dict,
    yield_pct: float | None,
    net_price: float | None,
    full_price: float | None,
) -> bool:
    """没报新价格，视为还是这笔成交价。报了价格就必须和成交价一致，不能借改量把价格一起改掉。"""
    if yield_pct is None and net_price is None and full_price is None:
        return True
    if yield_pct is not None and not _num_close(yield_pct, deal_fields.get('yield_pct')):
        return False
    if net_price is not None and not _num_close(net_price, deal_fields.get('net_price')):
        return False
    if full_price is not None and not _num_close(full_price, deal_fields.get('full_price')):
        return False
    return True


_DEAL_AMEND_KEYS = frozenset({
    'volume_wan',
    'volume_parts_wan',
    'agreement_no',
    'settlement_raw',
    'clearing_time',
    'delivery_date',
    'delivery_date_cn',
    'delivery_date_full_cn',
    'settlement_form',
    'settlement_date_short',
    'settlement_date_display',
    'counterparty_name',
    'counterparty_from_session',
    'our_account_raw',
    'counterparty_account_raw',
    'account_allocations',
    'unassigned_account_allocations',
    'counterparty_account_allocations',
    'account_allocation_message_id',
    'seller_raw',
    'buyer_raw',
    'exercise_flag',
    'exercise_type',
    'is_exercise',
})
_DEAL_CP_RE = re.compile(
    r'(?:(?:交易)?对手方?(?:机构)?|对方机构|出给)\s*[:：]?\s*'
    r'(?:(?:改|更改|更正|换|调整)(?:为|成|到|至)?)?\s*([A-Za-z0-9\u4e00-\u9fff（）()]{2,40})'
)
# 开新询价：量属于新询价，不回写已有成交。继续出/继续要/还要即使无量价或价格相同也算新序列。
_NEW_INQUIRY_VOLUME_RE = re.compile(
    r'继续(?:出|要)|还要(?:\s*\d|[!！。.~～吧哈呀啦]*$)|再(?:给|出|来|要|拿)|还有\s*\d|续量|另开|(?:来|拿)\s*\d'
)
_NEW_TRADE_RE = re.compile(
    r'(?:另(?:外|起|开|做|成交|算)?|新(?:的|开|增|做|成交)?|独立(?:做|开)?|再(?:来|做|加|开|成交))'
    r'\s*(?:一|1)\s*(?:笔|单)|(?:这|本)(?:笔|单)(?:交易)?\s*(?:另算|单独算|独立算)'
)
# 改原成交的量：必须是改量用语。裸价格补丁、继续出/继续要不走这里。
_AMEND_DEAL_VOLUME_RE = re.compile(
    r'改(?:成交)?(?:数量|量|金额|面值|面额)|(?:成交)?(?:数量|量|金额|面值|面额)\s*'
    r'(?:(?:从|由)[\d,. 万亿元KkWwEeDd+]+)?(?:改|更正|调整|变更|增加?|减少?|加)(?:为|成|到|至)?'
    r'|(?:^|[，,。；;\s])(?:改为|改成|改到)\s*\d'
)
_NON_DEAL_CHANGE = re.compile(
    r'询价|报价|报量|挂单|撤单|市场|成交量统计|统计成交量|全天成交|(?:今天|今日|昨日)的?成交量|累计成交|'
    r'如果|假如|假定|假设|要是|若是|倘若|万一|的话|是否|暂不|别改|先不|不要|无需|不用|不改|未改|没改'
)


def _amends_deal_volume(line: str) -> bool:
    return bool(_AMEND_DEAL_VOLUME_RE.search(line) and not (
        _AMEND_REFUSAL.search(line) or _NON_DEAL_CHANGE.search(line) or CONDITIONAL_RE.search(line)
    ))


_SIZE_FIELD = r'(?:数量|量|面额|面值|金额)'
_KEEP_TERM = re.compile(r'(?:但(?:是)?\s*)?(?P<field>价格?|收益率|净价|全价|' + _SIZE_FIELD + r')\s*(?:保持)?不变')
_SPOT_SIZE_TOKEN = re.compile(rf'(?<![\d.,A-Za-z]){_SPOT_SIZE_EXPR}(?![\d.%号]|[a-zA-Z])', re.I)
_SIZE_DELTA = re.compile(r'(增加?|追加|加|减少?|缩减)\s*$')
_SIZE_CHANGE = re.compile(r'(?:改|更正|变更|调整|增加?|减少?|加|追加|缩减)(?:为|成|到|至)?\s*$')
_SIZE_REPLACEMENT = re.compile(
    rf'(?:(?:把|将|请|麻烦|这笔|该笔)\s*)*(?P<original>原(?:来|先|本)?|之前|此前)?\s*'
    rf'(?P<field>(?:成交)?{_SIZE_FIELD})?\s*(?:从|由|是|为|[:：])?\s*'
    rf'(?P<old>{AMOUNT_CN_PATTERN}|\d[\d.,+A-Za-z万亿元个百千 \t]*?)\s*(?:不要了)?\s*[,，;；]?\s*'
    r'(?P<now>现在|现)?\s*(?P<change>改|修改|更正|调整|变更|换|更改)?(?:成|到|至|为|是)?\s*'
    rf'(?:{_SIZE_FIELD}\s*)?(?P<new>{AMOUNT_CN_PATTERN}|\d[\d.,+A-Za-z万亿元个百千 \t]*)[!！。~～]*', re.I,
)
_SIZE_CHANGE_FRAGMENT = re.compile(
    rf'(?<![\d.])(?:\d{{2,}}|\d[\d.,]*\s*{AMOUNT_UNIT_PATTERN})\s*(?:不要了)?\s*[,，;；]?\s*'
    r'(?:(?:现(?:在)?)?\s*(?:改|修改|更正|调整|变更|换|更改)|现在)(?:成|到|至|为|是)?\s*[-+]?\d', re.I,
)
_PROTECTED_NUMBER = re.compile(
    r'(?:约定号|协议号|编号|订单号|账号|帐号|尾号|席位号|产品号|户名|账户|产品|票面利率|票息|折扣率?|利差|久期|'
    r'清算(?:日期|日|时间)?|交割(?:日期|日|时间)?|结算(?:日期|日|时间)?)'
    r'\s*(?:(?:修改|更正|调整|改|变更|换)(?:为|成|到|至)?|[:：=是为])?\s*'
    r'(?:[A-Za-z\u4e00-\u9fff]{0,24})?[\[【(]?[A-Za-z_-]*\d[\d./-]*(?:%|号|日|bp)?', re.I,
)


def _spot_size_terms(text, *, priced_quote=False, cash_offer=False):
    """在已排除标的与清算等要素的行上按原坐标选量，旧量和增减操作待目标唯一后核对。"""
    text = chinese_amount_view(text)
    # 单独的方向性报量允许“收 1K+”表示起报量。修改、加总及成交指令缺少后一项仍拒绝。
    if re.fullmatch(rf'\s*(?:可|能|还|有|可以|最多)?(?:出|收|买|卖|bid|ofr|offer)\s*'
                    rf'{AMOUNT_NUMBER_PATTERN}\s*{AMOUNT_UNIT_PATTERN}\+\s*', text, re.I):
        text = text.rstrip()[:-1]
    spans, rejected = amount_expression_spans(text, domain='spot')
    if re.search(r'[一二三四五六七八九十百两]+[千万元亿]|\d千(?:\d|$)', re.sub(r'(?<=\d)百(?=万)', ' ', text)):
        return [], True, None, None
    # 有明确数量动作时，第二个无单位数也在数量位。定向报价须另有独立价格。
    named = bool(re.search(_SIZE_FIELD, text))
    if cash_offer and len(spans) == 1:
        a, b, _, _ = spans[0]
        # 净价、全价旁的非整百小整数还可能是报盘缩写。保留原模型仲裁，明确改量除外。
        if (text[a:b].isdigit() and not text[a:b].endswith('00')
                and not _PRODUCT_CHANGE_RE.search(text) and not _SIZE_DELTA.search(text[:a])):
            spans.clear()
    priced_quote = (priced_quote and not re.search(r'[-−－—–负~～至或/]', text)
                    and bool(re.search(r'(?<![\d.])\d{1,2}\.\d+(?![\d.]|\s*(?:万|亿|元|kw?|ed?|w))', text, re.I)))
    for m in _SPOT_SIZE_TOKEN.finditer(text):
        if any(b > m.start() and a < m.end() for a, b, *_ in (*spans, *rejected)):
            continue
        token = m[0]
        before = text[:m.start()].rstrip()
        if re.search(r'退(?:到|至)?$|估值\s*[+-]$|(?:价格?|收益率|净价|全价)(?:改为|改成|改到)?$', before):
            continue
        explicit = named and _SIZE_CHANGE.search(before)
        if not (explicit or priced_quote or re.fullmatch(r'(?:\d{1,3}(?:,\d{3})+(?:\.\d+)?|[1-9]\d*00(?:\.00)?)', token)):
            continue
        value, parts = parse_amount_expression(token, domain='spot')
        if value is not None:
            spans.append((m.start(), m.end(), value, parts))
        elif explicit:
            rejected.append(m.span())
    spans.sort()
    old = delta = None
    if len(spans) == 2:
        left, right = spans
        between = text[left[1]:right[0]]
        if (_SIZE_CHANGE.search(between) and not re.search(r'价|收益率|行权|清算|交割', between)
                and re.search(r'原(?:来)?(?:的)?(?:数量|量|金额|面值|面额)?|从|由', text[:left[0]])):
            old = left[2]
        elif (text[left[0]:left[1]].isdigit() and re.search(AMOUNT_UNIT_PATTERN + r'$', text[right[0]:right[1]], re.I)
              and re.search(r'\d+\.\d+%?\s*(?:行权|到期)?\s*(?:卖|出|给|收|买|要)\s*$', text[:left[0]])
              and re.search(r'[\u4e00-\u9fff]', between)
              and not re.search(r'分|余|剩|另|再|加|减|改|合计|总共|各|出|收|买|卖|给|要|价', between)):
            # 单券定向复述中，报量位的裸数与后文明确带单位的当前量并存，以明示量为准。
            spans = [right]
    if spans:
        prefix = text[:spans[-1][0]]
        op = _SIZE_DELTA.search(prefix)
        if op and named:
            delta = -1 if op[1].endswith(('减', '少')) else 1
    if len(spans) > 1 and old is None:
        rejected.append((spans[0][0], spans[-1][1]))
    return spans, bool(rejected), old, delta


def _set_size_parts(fields, parts, prefix=''):
    key = prefix + 'volume_parts_wan'
    if parts and len(parts) > 1:
        fields[key] = list(parts)
    else:
        fields.pop(key, None)


def _quantity_replacement(text):
    """旧量只做等值校验。无字段名时须是完整的数量替换，不能截取价款、约定号或条件句。"""
    if len(text) > 240 or not re.search(r'改|更正|调整|变更|换|现', text):
        return None
    text = re.sub(r'[,，;；]\s*(?:但(?:是)?)?(?:价格?|收益率|净价|全价)\s*(?:保持)?不变[!！。~～]*$', '', text)
    match = _SIZE_REPLACEMENT.fullmatch(text)
    if not match or not (match['change'] or match['original'] and match['now']):
        return None
    old, _ = parse_amount_expression(match['old'], domain='spot')
    new, parts = parse_amount_expression(match['new'], domain='spot')
    if not (match['field'] or old or re.search(AMOUNT_UNIT_PATTERN, text, re.I)):
        return None
    return match, old, new, parts


def _quantity_view(state, text):
    """改量预判只看本次指令。等长遮蔽标的及参考成交，原文留给后续逐行定位。"""
    if len(text) > 500 or not re.search(r'改|更正|调整|变更|换|现在|现改', text):
        return text, None
    anchors, known = _match_explicit_bonds_in_text(state, text)
    explicit = _instrument_spans(text)
    if anchors and any(not any(c<=a and b<=d for c,d in known) for a,b in explicit):
        # 一段已知简称不能授权吞掉同句未命中的完整券码、市场或期次。
        anchors=[]
    view = list(text)
    for a, b in (*known, *explicit):
        view[a:b] = ' ' * (b - a)
    result = _mask_market_trades(''.join(view), [])
    return result, anchors if known or explicit else None


def _incomplete_quantity_change(text):
    """不完整的换量、疑问式换量和其他字段的前后值不能拆成独立撤单或收益率。"""
    if not re.search(r'改|更正|调整|变更|换|现在', text):
        return False
    if _TICKET_AGREEMENT.search(text):
        # 约定号是成交选择条件。后续指令交给按约定号校验的严格改单路径。
        return False
    for fragment in _SIZE_CHANGE_FRAGMENT.finditer(text):
        # 券名末尾的期号用于定位原询价，不能当成新价格前的旧数量。
        if not any(name.start() <= fragment.start() < name.end() for name in _bond_name_matches(text)):
            return True
    for token in _PROTECTED_NUMBER.finditer(text):
        if re.match(r'\s*(?:改|修改|更正|调整|变更|换|更改)(?:成|到|至|为)?\s*[^\d,，;；\n]{0,24}\d', text[token.end():]):
            return True
    return False


# 先把「要改成交」说出来。没有这句话，也没有引用上一笔成交时，后面的量价都不是改成交。
_DEAL_AMEND_ARM_RE = re.compile(
    r'改成交|要改成交|修改成交|机构改一下|改一下机构|成交改一下|改一下成交'
)
_CP_LABEL = r'(?:(?:交易)?对手方?(?:机构)?|对方机构|(?:买入?|卖出?)方机构|机构)'
_AMEND_TRADE_PREFIX = re.compile(
    r'^(?:(?:老板|麻烦|请|刚才|刚刚|前面|这笔|那笔|上(?:一)?笔|上一单|上一张|最后一笔|成交单?|更正)'
    r'[\s，,、:：]*)+(?=(?:把|改|更改|更正)?' + _CP_LABEL + r')'
)
_CP_RENAME_RE = re.compile(
    rf'^(?:把)?{_CP_LABEL}\s*(?:改|更正|更改|换)(?:为|成|到)?\s*(\S+)$'
    rf'|^(?:(?:改|更正|更改){_CP_LABEL}(?:为|成|到)?\s*'
    r'|改(?!为|成|到|量|数量|金额|成交|一下|清算|交割|行权|到期|价|净价|全价|收益率|户|账户|产品|方向|券|期限|日期|时间))(\S+)$'
)
# 明确改清算（「清算改为明天+0」「清算更正为12.20+0」「改清算明天+0」）：只改清算，不改对手
_SETTLE_AMEND_RE = re.compile(
    r'^(?:把)?(?:清算|交割)(?:速度|日期|时间)?\s*(?:改|更正|更改|换)(?:为|成|到)?\s*(\S+)$'
    r'|^(?:改|更正|更改)(?:清算|交割)(?:速度|日期|时间)?(?:为|成|到)?\s*(\S+)$'
)
# 显式修改成交锁定项（债券/价格/方向），命中独立成交或唯一当日成交时统一报 DEAL_LOCKED
_LOCKED_DEAL_FIELD_AMEND_RE = re.compile(
    r'(?:(?:价格?|收益率|净价|全价|点位|方向|交易方向|买卖方向|债券|券码|标的)\s*(?:改为|改成|改一下|改下|改|更正|调整|变更|修改|更改|换成|换为)'
    r'|(?:改为|改成|改|更正|调整|变更|修改|更改|换成|换为)\s*(?:价格?|收益率|净价|全价|方向|买入|卖出|bid|ofr|offer|债券|券码|标的)'
    r'|(?:^|(?:这笔|该笔|本笔|那笔)\s*)(?:改为|改成|改|更正|调整|变更|修改|更改)\s*(?:为|成|到|至)?\s*\d{1,2}\.\d+(?!\d)(?:\s*%)?(?!\s*(?:kw|k|ed|e|w|千万|万|亿|元|年|月|日|天|\+)))',
    re.I,
)
# 成交单所在消息里的明确改口词（「更正：<成交单>」「改一下 <成交单>」「刚才那笔更正为 <成交单>」）：与引用同等，是改成交入口
_TICKET_CORRECTION_RE = re.compile(
    r'更正|订正|纠正|修正|更改|改一下|改成交|修改成交|要改成交|成交改一下|刚才(?:那|这)?(?:笔|张|个)?(?:改|换)'
)
_CP_RENAME_REJECT = frozenset({'bid', 'ofr', 'offer', '买入', '卖出', '行权', '到期', '一下', '成交'})
_AMEND_REFUSAL = re.compile(r'不(?:要|必|用|需)?|无需|别|取消|暂缓|先缓|没(?:有|法)|未(?:经|能)|[?？]|吗|能否|是否|可否')
_DURATION_RE = re.compile(r'(?<![\d.])\d+(?:\.\d+)?\s*(?:分钟|小时|秒钟?|个钟头)')
# 我方完整新报价里的显式方向词（如「257357.SH 25华源C2 2.38bid」「… 2.2175行权 ofr」）。
_EXPLICIT_QUOTE_DIR_RE = re.compile(r'(?i)(?<![a-z])(?:bid|ofr|offer)(?![a-z])|买入|卖出')


def _deal_exercise_flag(line: str) -> str | None:
    correction = re.search(r'(?:改|调整|更正|更改)(?:为|成)?\s*(到期|行权)(?!日)', line or '')
    if correction:
        return correction[1]
    if '行权' in (line or ''):
        return '行权'
    if re.search(r'到期(?:\s|$|[)）,，*])', line or ''):
        return '到期'
    return None


def _extract_deal_counterparty(line: str) -> str | None:
    matched = _DEAL_CP_RE.search(line or '')
    if not matched:
        return None
    name = matched.group(1).strip(' ：:，,。')
    return name or None


def _remember_new_deal(state: dict, deal: dict) -> None:
    """成交单一旦生成就钉住出生快照。本轮后续询价不能再改它的量价。"""
    deal_id = deal.get('deal_id')
    if not deal_id:
        return
    source = (state.get('sources') or {}).get(str(deal.get('source_message_id'))) or {}
    # 无时间的导入也有会话日桶；不能仅因当前行缺失时间而让真实成交退出去重窗口。
    deal.setdefault('trade_day', _business_date(source) if source.get('message_time') else state.get('business_date'))
    if source.get('message_time'):
        deal['trade_time'] = source['message_time']
    state.setdefault('_deal_born', {})[str(deal_id)] = copy.deepcopy(deal)


_EXPLICIT_PRICE_AMEND_RE = re.compile(
    r'^(?:请|麻烦|帮我|把|将)?(?:这笔|该笔|本笔|那笔)?(?:的)?\s*'
    r'(?:(?:成交)?(?P<pkind>净价|全价|收益率|价格?|价)\s*(?:改|修改|更改|更正|调整|变更)(?:一下|下)?(?:为|成|到|至)?\s*(?P<pval>\d{1,3}(?:\.\d+)?)%?'
    r'|(?:改|修改|更改|更正|调整|变更)(?:一下|下)?(?:成交)?(?P<pkind2>净价|全价|收益率|价格?|价)(?:为|成|到|至)?\s*(?P<pval2>\d{1,3}(?:\.\d+)?)%?'
    r'|(?:这笔|该笔|本笔|那笔)\s*(?:改|修改|更改|更正|调整|变更)(?:为|成|到|至)\s*(?P<pval3>\d{1,2}\.\d+)%?)'
    r'[!！。~～]*$',
    re.I,
)


def _parse_explicit_price_amend(part: str) -> tuple[str, float] | None:
    m = _EXPLICIT_PRICE_AMEND_RE.fullmatch((part or '').strip())
    if not m:
        return None
    pkind = m.group('pkind') or m.group('pkind2') or '价格'
    try:
        pval = float(m.group('pval') or m.group('pval2') or m.group('pval3'))
    except (TypeError, ValueError):
        return None
    if '净价' in pkind:
        return ('net_price', pval) if 10.0 <= pval <= 500.0 else None
    if '全价' in pkind:
        return ('full_price', pval) if 10.0 <= pval <= 500.0 else None
    return ('yield_pct', pval) if 0.3 <= pval <= 15.0 else None


def _has_explicit_live_deal_ref(state: dict, message: dict) -> dict | None:
    ref = _build_reference_context(state, message)
    if ref.get('readonly_recovered'):
        return None
    if not (ref.get('has_reference') or message.get('target_quote_id')):
        return None
    return _reply_targets_deal(state, message)


def _seal_prior_deals(state: dict, prior: dict[str, dict], *, allow_withdraw: bool) -> None:
    """硬规则：已有成交只有被授权的改成交能改白名单字段。债券与方向一律还原；价格仅在明确引用成交单改价时放行。"""
    allowed = {str(x) for x in (state.pop('_deal_amend_allow', []) or [])}
    price_allowed = {str(x) for x in (state.pop('_deal_price_amend_allow', []) or [])}
    supplement_allowed = {str(x) for x in (state.pop('_deal_supplement_allow', []) or [])}
    confirm_allowed = {str(x) for x in (state.pop('_deal_confirm_allow', []) or [])}
    born = state.pop('_deal_born', {}) or {}
    snaps = dict(prior)
    snaps.update(born)
    deals = state.setdefault('deals', [])
    by_id = {str(d.get('deal_id')): d for d in deals if d.get('deal_id')}
    # S7：成交后账户分配只补写本方户名与分配明细，封印时保留这几个字段，其余字段照常还原
    supplement_values = {
        did: {k: copy.deepcopy((by_id[did].get('fields') or {}).get(k)) for k in _DEAL_SUPPLEMENT_KEYS}
        for did in supplement_allowed
        if did in by_id
    }
    # 确认链：本轮被确认单确认的成交，保留状态、版本、确认链与补充的非锁定字段（债券、价格、方向、量照常还原）
    confirm_values = {
        did: (
            {k: copy.deepcopy((by_id[did].get('fields') or {}).get(k)) for k in _DEAL_CHAIN_SUPPLEMENT_KEYS if k in (by_id[did].get('fields') or {})},
            {k: copy.deepcopy(by_id[did].get(k)) for k in _DEAL_CHAIN_TOP_KEYS if k in by_id[did]},
        )
        for did in confirm_allowed
        if did in by_id
    }
    # 只能补原来缺失的价型，已锁定的任何价格都不能覆盖。
    for did, (confirmed, _) in confirm_values.items():
        original = (snaps.get(did) or {}).get('fields') or {}
        current = by_id[did]['fields']
        if _same_ticket_prices(original, current):
            confirmed.update({k: current[k] for k in _OFFER_PRICE_KEYS
                              if original.get(k) is None and current.get(k) is not None})
    for deal_id, snap in snaps.items():
        current = by_id.get(deal_id)
        if current is None:
            deals.append(copy.deepcopy(snap))
            continue
        snap_fields = copy.deepcopy(snap.get('fields') or {})
        if deal_id in allowed:
            deal_keys = (
                _DEAL_AMEND_KEYS | {'yield_pct', 'net_price', 'full_price', 'price_form', 'price_display'}
                if deal_id in price_allowed
                else _DEAL_AMEND_KEYS
            )
            current_fields = current.setdefault('fields', {})
            for key, value in list(current_fields.items()):
                if key not in deal_keys:
                    current_fields[key] = copy.deepcopy(snap_fields.get(key))
            for key, value in snap_fields.items():
                if key not in deal_keys:
                    current_fields[key] = copy.deepcopy(value)
            if current.get('status') != snap.get('status') and not (allow_withdraw and current.get('status') == 'withdrawn'):
                current['status'] = snap.get('status')
            continue
        current['fields'] = snap_fields
        if not (allow_withdraw and current.get('status') == 'withdrawn'):
            current['status'] = snap.get('status')
        if allow_withdraw and current.get('status') == 'withdrawn':
            continue
        for key in ('version', 'updated_message_id', 'confirmation_stage', 'evidence_text'):
            if key in snap:
                current[key] = copy.deepcopy(snap.get(key))
    for did, vals in supplement_values.items():
        cur = by_id.get(did)
        if cur is None:
            continue
        cur_fields = cur.setdefault('fields', {})
        for k, v in vals.items():
            cur_fields[k] = v
    for did, (f_vals, top_vals) in confirm_values.items():
        cur = by_id.get(did)
        if cur is None:
            continue
        cur.setdefault('fields', {}).update(f_vals)
        cur.update(top_vals)


def _refresh_deal_results(state: dict, deal_results: list[dict]) -> None:
    by_id = {str(d.get('deal_id')): d for d in (state.get('deals') or []) if d.get('deal_id')}
    # 同一条消息内先列单再更正时，只发布该编号最终状态。不同成交编号保持原顺序。
    refreshed = []
    seen = set()
    for item in deal_results:
        did = str((item or {}).get('deal_id') or '')
        if did and did in seen:
            continue
        seen.add(did)
        refreshed.append(copy.deepcopy(by_id[did]) if did in by_id else item)
    deal_results[:] = refreshed


def _bond_identity_conflict(name_a: str | None, name_b: str | None) -> bool:
    return bond_name_conflict(name_a, name_b)


def _norm_compare_text(text: str | None) -> str:
    return re.sub(r'\s+', '', norm_spot_text(text or ''))


def _build_reference_context(state: dict, message: dict) -> dict:
    """归纳当前消息的引用：被引消息编号、可用的被引原文（快照优先）、被引消息已识别出的报价/询价/成交 ID。"""
    rr = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
    snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
    rctx = message.get('reply_context') if isinstance(message.get('reply_context'), dict) else None
    ref_mid = str(message.get('reply_to_message_id') or rr.get('message_id') or (snap or {}).get('message_id')
                  or (rctx or {}).get('message_id') or '').strip() or None
    snap_text = str((snap or {}).get('raw_text') or (snap or {}).get('text') or '')
    stored_src = (state.get('sources') or {}).get(ref_mid) if ref_mid else None
    stored_text = str((stored_src or {}).get('raw_text') or '') if isinstance(stored_src, dict) else ''
    text, source, diverged = '', None, False
    if snap_text.strip():
        text, source = snap_text, 'reply_snapshot'
        if stored_text.strip():
            a, b = _norm_compare_text(snap_text), _norm_compare_text(stored_text)
            # 会话状态里的原文可能因压缩被截断（100/240/500 字），只比较已保留的前缀
            truncated_prefix = a.startswith(b) and len(stored_text) >= 100
            diverged = not (a == b or truncated_prefix)
    elif stored_text.strip():
        text, source = stored_text, 'state_source'
    elif rctx and str(rctx.get('raw_text') or '').strip():
        text, source = str(rctx['raw_text']), 'reply_context'
    linked_ids = list((state.get('message_quote_links') or {}).get(ref_mid, [])) if ref_mid else []
    if ref_mid and not linked_ids:
        linked_ids = [row[1] for row in (state.get('turn_links') or {}).get(ref_mid, ())
                      if isinstance(row, (tuple, list)) and len(row) == 3 and row[1]]
    # 会话压缩可能先移除旧消息索引，仍可用实体保留的来源编号恢复真实引用关系。
    if ref_mid and not linked_ids:
        for group, key in (('inquiries', 'inquiry_id'), ('quotes', 'quote_id')):
            for item in state.get(group) or []:
                if ref_mid in (item.get('source_message_ids') or []) or ref_mid in (
                    item.get('created_message_id'), item.get('source_message_id'), item.get('updated_message_id')
                ):
                    linked_ids.append(item[key])
    if ref_mid:
        # 压缩后来源索引可能只剩父询价。确认链中的真实消息号仍能精确定位原成交。
        for deal in state.get('deals', ()):
            if deal.get('deal_id') not in linked_ids and (
                deal.get('source_message_id') == ref_mid or any(c.get('message_id') == ref_mid for c in _deal_chain(deal))
            ):
                linked_ids.append(deal['deal_id'])
    readonly_recovered = bool(
        ref_mid
        and stored_src is None
        and not linked_ids
        and (snap_text.strip() or (rctx and str(rctx.get('raw_text') or '').strip()))
    )
    # 历史投影只允许补充与真实消息属于同一对象的线索，不能覆盖状态里已保存的来源。
    if rctx:
        state_has_ref = bool(linked_ids) or stored_src is not None
        parents = {d.get('inquiry_id') for d in state['deals'] if d.get('deal_id') in linked_ids}
        existing_by_group = {
            group: {o.get(key) for o in (state.get(group) or ()) if isinstance(o, dict) and o.get(key)}
            for group, key in (('inquiries', 'inquiry_id'), ('quotes', 'quote_id'), ('deals', 'deal_id'))
        }
        rctx_recovered = []
        for group, key in (('inquiries', 'inquiry_id'), ('quotes', 'quote_id'), ('deals', 'deal_id')):
            for item in rctx.get(group) or ():
                if not isinstance(item, dict) or not item.get(key):
                    continue
                eid = item[key]
                if state_has_ref:
                    if eid not in linked_ids and not (group == 'inquiries' and eid in parents):
                        diverged = True
                else:
                    if eid in existing_by_group[group]:
                        diverged = True
                    elif eid not in rctx_recovered:
                        rctx_recovered.append(eid)
        if not diverged and rctx_recovered:
            linked_ids.extend(rctx_recovered)
            readonly_recovered = True
    return {
        'ref_message_id': ref_mid,
        'has_reference': bool(ref_mid or text.strip()),
        'text': text,
        'text_source': source,
        'linked_ids': linked_ids,
        'diverged': diverged,
        'readonly_recovered': readonly_recovered,
        'context': rctx,
    }


def _lot_reference_ids(message: dict, reference: dict | None) -> set[str]:
    """明确指定的报价编号优先于整条被引消息中的关联编号。"""
    explicit = message.get('target_quote_id') or (reference or {}).get('resolved_offer_id')
    if explicit:
        return {str(explicit)}
    return {str(key) for key in (reference or {}).get('linked_ids') or [] if key}


def _lot_is_referenced(item: dict, refs: set[str]) -> bool:
    return bool(refs) and (
        any(item.get(k) in refs for k in ('inquiry_id', 'business_quote_id', 'quote_id', 'deal_id'))
        or bool(refs.intersection(item.get('related_quote_ids') or []))
    )


def _stale_offer_reply(state, message, reference, text):
    """同一报价编号升版后，旧消息仍可定位改口对象，不能授权承接新价量。"""
    source_id = reference.get('ref_message_id')
    if (_is_pure_ack(text) or re.search(r'成交|拍板|^(?:点|拿|收|要)(?:了|吧)?$|\bdone\b', text, re.I)):
        focus = state.get('conversation_focus') or {}
        affected = _lot_reference_ids(message,reference)
        if not affected and not reference['has_reference'] and not _match_explicit_bonds_in_text(state,text)[0]:
            affected = set(focus.get('ids') or focus.get('group_ids') or [])
        if affected and any(q['quote_id'] in affected and q.get('status') in ('cancelled','expired','superseded')
                            for q in state['quotes']):
            return True
        if affected and any(i['inquiry_id'] in affected and i.get('source_withdrawn')
                            for i in state['inquiries']):
            return True
    if not source_id or not (_is_pure_ack(text) or spot_sized_action(text) or re.search(
            r'成交|拍板|给我|给你|给您|点|收|拿|要|(?<![a-z])(?:done|tkn|gvn|all)(?![a-z])', text, re.I)):
        return False
    if _amends_deal_volume(text) or _NEW_INQUIRY_VOLUME_RE.search(text) or _reply_deals(state, message):
        return False
    refs = _lot_reference_ids(message, reference)
    order = {key: i for i, key in enumerate(state.get('seen_message_ids', ()))}
    for group in ('quotes', 'inquiries'):
        for item in state[group]:
            if not _lot_is_referenced(item, refs):
                continue
            changed = item.get('terms_changed_message_id')
            if changed and source_id != changed and order.get(source_id, -1) < order.get(changed, len(order)):
                return True
    return False


def _quote_reference_conflict(state, message, reference, text, *, accepting=False):
    """明示的单券报价必须与指定档位相容。多券引用只要求其中有一只相符。"""
    refs = _lot_reference_ids(message, reference)
    if (not refs or not text or '\n' in text
            or (not accepting and (not _EXPLICIT_QUOTE_DIR_RE.search(text) or _LOT_ACTION_RE.search(text)))
            or len(_bond_mention_starts(text, state)) != 1):
        return False
    code, market, name, _ = _extract_new_bond_from_line(text)
    if not (code or name):
        return False
    known = [row['fields'] for group in ('quotes', 'inquiries', 'deals') for row in state[group]
             if _lot_is_referenced(row, refs)]
    for fields in known:
        if market and fields.get('market') and market != fields['market']:
            continue
        if code and fields.get('bond_code') and code != split_code_market(fields['bond_code'])[0]:
            continue
        old = fields.get('bond_name')
        if name and old and _bond_identity_conflict(name, old):
            continue
        if not (name and old) or code and fields.get('bond_code'):
            return False
        if _norm_bond_name_key(name) == _norm_bond_name_key(old) or _bond_name_extension(old, name):
            return False
    return bool(known)


def _reference_bond_keys(state: dict, reference: dict | None) -> set[str]:
    """被引消息涉及的债券键：被引消息链接的询价/报价 + 被引原文里能识别出的已知债券。"""
    if not reference or not reference.get('has_reference'):
        return set()
    bkeys: set[str] = set()
    ids = set(reference.get('linked_ids') or [])
    for inq in state.get('inquiries', []):
        if inq.get('inquiry_id') in ids or ids & set(inq.get('related_quote_ids') or []):
            bkeys.add(_bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name')))
    for q in state.get('quotes', []):
        if q.get('quote_id') in ids:
            bkeys.add(_bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name')))
    for d in state.get('deals', []):
        if d.get('deal_id') in ids or (d.get('inquiry_id') and d.get('inquiry_id') in ids):
            df = d.get('fields') or {}
            if df.get('bond_code') or df.get('bond_name'):
                bkeys.add(_bond_key(df.get('bond_code'), df.get('bond_name')))
    rctx = reference.get('context') if isinstance(reference.get('context'), dict) else None
    if rctx:
        for key in ('inquiries', 'quotes', 'deals'):
            for item in rctx.get(key) or []:
                if not isinstance(item, dict):
                    continue
                if any(item.get(ik) in ids for ik in ('deal_id', 'inquiry_id', 'quote_id')):
                    if_src = item.get('fields') if isinstance(item.get('fields'), dict) else item
                    if if_src.get('bond_code') or if_src.get('bond_name'):
                        bkeys.add(_bond_key(if_src.get('bond_code'), if_src.get('bond_name')))
    text = norm_spot_text(reference.get('text') or '')
    if text:
        ancs, _ = _match_explicit_bonds_in_text(state, text)
        bkeys.update(a['bond_key'] for a in ancs if a.get('bond_key'))
        for ln in text.splitlines():
            code, _, name, _ = _extract_new_bond_from_line(ln)
            if code or name:
                k = _find_anchor_key(state, code, name)
                if k:
                    bkeys.add(k)
    # 债券键在锚点表里可能已从 NAME:xxx 升级为 CODE:xxx，统一映射到锚点主键
    normalized: set[str] = set()
    for k in bkeys:
        anc = (state.get('bond_anchors') or {}).get(k)
        normalized.add(anc['bond_key'] if anc else k)
    return normalized


def _reference_price_for_anchor(reference: dict | None, anchor: dict | None) -> float | None:
    """有引用时尾数的锚点：被引消息里该券的价格（被引原文优先，其次被引消息识别结果）。"""
    if not reference or not anchor:
        return None
    text = norm_spot_text(reference.get('text') or '')
    aliases = sorted(
        {a for a in (anchor.get('aliases') or _build_bond_aliases(anchor.get('bond_name'), anchor.get('bond_code'), anchor.get('market'))) if isinstance(a, str) and len(a) >= 2}
        | ({str(anchor['bond_code'])} if anchor.get('bond_code') else set()),
        key=len,
        reverse=True,
    )
    if text and aliases:
        for ln in text.splitlines():
            hit = next((al for al in aliases if al in ln), None)
            if hit is None:
                continue
            work, _meta = _mask_quote_metadata(ln)
            work = SETTLEMENT_TOKEN_RE.sub(' ', work)
            work = TENOR_TOKEN_RE.sub(' ', work)
            work = BOND_CODE_FULL_RE.sub(' ', work)
            for al in aliases:
                work = work.replace(al, ' ')
            for m in re.finditer(r'(?<![0-9.])(\d+\.\d+)(?![0-9])', work):
                val = float(m.group(1))
                if 0.3 <= val <= 15.0:
                    return val
    rctx = reference.get('context') if isinstance(reference.get('context'), dict) else None
    if rctx:
        akey = anchor.get('bond_key')
        for key, fields in (('inquiries', ('yield_pct', 'counter_yield_pct')), ('quotes', ('ofr_yield_pct', 'bid_yield_pct')), ('deals', ('yield_pct',))):
            for item in rctx.get(key) or []:
                if not isinstance(item, dict):
                    continue
                item_f = item.get('fields') if isinstance(item.get('fields'), dict) else item
                if _bond_key(item_f.get('bond_code'), item_f.get('bond_name')) != akey and not (
                    item_f.get('bond_name') and item_f.get('bond_name') == anchor.get('bond_name')
                ):
                    continue
                for fk in fields:
                    if isinstance(item_f.get(fk), (int, float)) and 0.3 <= float(item_f[fk]) <= 15.0:
                        return float(item_f[fk])
    return None


def _maybe_replay_reply_snapshot(state: dict, message: dict) -> dict:
    """被引消息不在会话里、且快照涉及的债券在会话中完全未知时，先把快照原文作为前序消息重放建态。

    只在「补齐缺失上下文」时重放：快照涉及的债券只要已在会话中出现，就只把快照当引用依据，绝不改写现有询价。
    """
    snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
    if not snap:
        return state
    smid = str(snap.get('message_id') or '').strip()
    stext = str(snap.get('raw_text') or '')
    sdir = snap.get('message_direction')
    if (
        not smid
        or not stext.strip()
        or sdir not in ('sent', 'received')
        or snap.get('content_type') == 'image'
        or smid == str(message.get('message_id'))
        or smid in (state.get('seen_message_ids') or [])
        or smid in (state.get('sources') or {})
    ):
        return state
    norm_text = norm_spot_text(stext)
    known, _ = _match_explicit_bonds_in_text(state, norm_text)
    if known:
        return state
    any_new = False
    for ln in norm_text.splitlines():
        code, _, name, _ = _extract_new_bond_from_line(ln)
        if code or name:
            if _find_anchor_key(state, code, name):
                return state
            any_new = True
    if not any_new:
        quotes, _ = parse_market_quotes(norm_text)
        for q in quotes:
            if q.get('bond_code') or q.get('bond_name'):
                if _field_anchor_key(state, q):
                    return state
                any_new = True
    if not any_new:
        return state
    synthetic = {
        'message_id': smid,
        'conversation_id': message['conversation_id'],
        'source_account_id': message.get('source_account_id'),
        'sender_id': None,
        'message_direction': sdir,
        'message_time': snap.get('message_time') or message.get('message_time'),
        'content_type': snap.get('content_type') or 'text',
        'raw_text': stext,
    }
    # CB-8 只读标的与锚点价恢复：快照含成交单或当前消息为正式回单核销时，绝不把未在库的历史快照伪造成可变成交/询价/报价实体。
    scratch = copy.deepcopy(state)
    replayed = process_spot_message(synthetic, scratch)['state']
    snapshot_has_deals = len(replayed.get('deals') or ()) > len(state.get('deals') or ())
    cur_norm = norm_spot_text(str(message.get('raw_text') or ''))
    cur_has_ticket = bool(parse_deal_tickets(cur_norm, message_direction=message.get('message_direction'))[0]) if cur_norm.strip() else False
    if snapshot_has_deals or cur_has_ticket:
        anchors = state.setdefault('bond_anchors', {})
        for akey, aval in (replayed.get('bond_anchors') or {}).items():
            if akey not in anchors and isinstance(aval, dict):
                ro_anchor = {
                    k: copy.deepcopy(aval[k])
                    for k in (
                        'bond_key', 'bond_code', 'bond_name', 'market', 'category', 'aliases',
                        'last_yield_pct', 'bid_yield_pct', 'ofr_yield_pct',
                        'bid_volume_wan', 'ofr_volume_wan', 'quote_side', 'tenor_raw',
                    )
                    if k in aval
                }
                ro_anchor['readonly_snapshot'] = True
                anchors[akey] = ro_anchor
        return state
    src = (replayed.get('sources') or {}).get(smid)
    if isinstance(src, dict):
        src['origin'] = 'reply_snapshot'
    return replayed


def _bond_mention_starts(line: str, state: dict) -> list[tuple[int, int]]:
    """返回一行内「不同债券」提及的跨度。

    - 只用完整券码与完整简称做识别（不用 2 字词干，避免「国开」「科城」这类发行人词干把一只券拆成两段）；
    - 同一只券的券码与简称（含已知锚点的全称子串）合并为一次提及；券码后紧跟简称也合并。
    """
    hits: list[tuple[int, int, str, str]] = []
    anchors = list((state.get('bond_anchors') or {}).values())
    occupied = [False] * len(line)

    def _claim(a: int, b: int, ident: str, kind: str) -> None:
        if a < 0 or b <= a or any(occupied[a:b]):
            return
        for i in range(a, b):
            occupied[i] = True
        hits.append((a, b, ident, kind))

    labels: list[tuple[str, str]] = []
    for anc in anchors:
        for lab in (anc.get('bond_name'), anc.get('bond_code')):
            if isinstance(lab, str) and len(lab.strip()) >= 4:
                labels.append((lab.strip(), anc['bond_key']))
    labels.sort(key=lambda x: -len(x[0]))
    for lab, ident in labels:
        start = 0
        while True:
            idx = line.find(lab, start)
            if idx < 0:
                break
            end = idx + len(lab)
            if not (lab.isdigit() and ((idx > 0 and line[idx - 1].isdigit()) or (end < len(line) and line[end].isdigit()))):
                _claim(idx, end, ident, 'code' if lab.isdigit() else 'name')
            start = end
    for cm in BOND_CODE_FULL_RE.finditer(line):
        code, _ = split_code_market(cm.group(0))
        _claim(cm.start(), cm.end(), _find_anchor_key(state, code, None) or f'CODE:{code}', 'code')
    for nm in _bond_name_matches(line, NEW_BOND_NAME_RE):
        cand = nm.group(0)
        if any(w in cand for w in NEW_BOND_NAME_STOPWORDS):
            continue
        _claim(nm.start(), nm.end(), _find_anchor_key(state, None, cand) or f'NAME:{cand}', 'name')
    if not hits:
        return []
    hits.sort()
    merged: list[list] = []
    for a, b, ident, kind in hits:
        # 同一只券，或「券码 + 紧随简称」（一码一名、中间只有空白/括号）才合并为一次提及
        if merged and (
            ident == merged[-1][2]
            or (kind != merged[-1][3] and merged[-1][3] != 'pair' and re.fullmatch(r'[\s()（）]*', line[merged[-1][1]:a] or ''))
        ):
            merged[-1][1] = max(merged[-1][1], b)
            merged[-1][3] = 'pair'
            continue
        merged.append([a, b, ident, kind])
    return [(m[0], m[1]) for m in merged]


def _split_multi_bond_lines(text: str, state: dict) -> str:
    """一句多券：在进入行情解析与口语归属前，把「方向头 + 券A 价量，券B 价量…」按券拆成多行。

    只拆满足以下条件的行：无期限/斜杠盘口/成交单特征；至少 2 次不同债券提及；首段前缀为空或只是方向词；
    每段在券名之外都带有自己的数字（价或量），或整行只有方向头加券名列表。
    """
    if not text:
        return text
    out_lines: list[str] = []
    changed = False
    for line in text.split('\n'):
        if (
            not line.strip()
            or TENOR_TOKEN_RE.search(line)
            or '/' in line
            or '出给' in line
            or '卖给' in line
            or '买自' in line
            or '单券汇总' in line
        ):
            out_lines.append(line)
            continue
        mentions = _bond_mention_starts(line, state)
        if len(mentions) < 2:
            out_lines.append(line)
            continue
        head = line[:mentions[0][0]].strip(' \t:：，,；;、')
        if head and not _DIRECTION_HEAD_RE.fullmatch(head):
            out_lines.append(line)
            continue
        starts = [a for a, _ in mentions]
        pieces = []
        for idx, (a, b) in enumerate(mentions):
            end = starts[idx + 1] if idx + 1 < len(starts) else len(line)
            piece = line[a:end].strip(' \t，,；;、')
            rest = (line[b:end])
            pieces.append((piece, bool(re.search(r'\d', rest))))
        all_have_numbers = all(has_num for _, has_num in pieces)
        none_have_numbers = not any(has_num for _, has_num in pieces)
        if not (all_have_numbers or (head and none_have_numbers)):
            out_lines.append(line)
            continue
        if head:
            out_lines.append(head)
        out_lines.extend(p for p, _ in pieces if p)
        changed = True
    return '\n'.join(out_lines) if changed else text


def is_formatted_market_quote(mq: dict, all_quotes: list[dict], raw_text: str) -> bool:
    """R2: 区分格式化行情与我方单边口语询价。单券期限本身不算行情指纹（避免 R188/R224 被当成行情反转方向）。"""
    ev = str(mq.get('evidence_text') or '')
    if len(all_quotes) >= 2 and (
        re.match(r'^\s*(?:今日(?:二级)?\s*)?(?:请示\s*)?(?:ofr|offer|bid)\s*[*~:：]+', raw_text, re.I)
        or re.search(r'\d+\.\d+%?(?:行权)?\s+ofr\s+\d{6,9}\s+', raw_text, re.I)
        or re.search(r'\d{1,3}(?:,\d{3})+\.00', raw_text)
        or any(
            q.get('tenor_raw')
            or q.get('valuation_cnbd') is not None
            or q.get('valuation_csi') is not None
            or q.get('coupon_pct') is not None
            or q.get('rating_raw')
            or '/' in str(q.get('evidence_text') or '')
            for q in all_quotes
        )
        or sum(1 for ln in raw_text.splitlines() if re.search(r'(?<![A-Za-z])(?:offer|ofr)(?![A-Za-z])', ln, re.I)) >= 3
    ):
        return True
    return bool(
        '/' in ev
        or mq.get('quote_side') in ('bilateral', 'pledge_quote')
        or mq.get('valuation_cnbd') is not None
        or mq.get('valuation_csi') is not None
        or mq.get('coupon_pct') is not None
        or mq.get('rating_raw')
        or mq.get('tags')
        or re.search(r'久期|发行量|发行规模|债券余额|当前余额|到期日|行权日|\(休\d+\)|\d{1,2}:\d{2}:\d{2}', ev)
    )


def _is_short_form_sent_quote(q: dict) -> bool:
    """保留兼容包装：凡是不满足单券重盘口元数据指纹的简式行均走口语询价通道。"""
    return not is_formatted_market_quote(q, [q], str(q.get('evidence_text') or ''))


def _short_form_quote_to_utterance(q: dict) -> str:
    text = str(q.get('evidence_text') or '').strip()
    side = q.get('quote_side')
    if (
        side in ('bid', 'ofr')
        and q.get('side_source') != 'default'
        and not re.search(r'(?<![A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])', text, re.I)
    ):
        text = f'{text} {side}'
    return text


def _wrapped_sent_inquiry(quotes: list[dict], raw: str, tail: str) -> str | None:
    """单券标题和紧接的价向是一句询价。标题没有报价时不能给它补默认方向。"""
    if len(quotes) != 1 or not tail:
        return None
    q = quotes[0]
    lines = [line.strip() for line in raw.splitlines() if line.strip()]
    if len(lines) != 2 or lines[1] != tail.strip() or q.get('side_source') != 'default':
        return None
    if not q.get('bond_code') or not q.get('bond_name') or not BOND_CODE_FULL_RE.search(lines[0]):
        return None
    if is_formatted_market_quote(q, quotes, raw) or any(
        q.get(k) is not None for k in ('yield_pct', 'volume_wan', 'net_price', 'full_price')
    ):
        return None
    if re.fullmatch(r'(?:\d+\.\d+\s*%?\s*(?:bid|ofr|offer)|(?:bid|ofr|offer)\s*\d+\.\d+\s*%?)', lines[1], re.I):
        return ' '.join(lines)
    return None


def _wrapped_counter_quote(text):
    """单券折行仅在首行完整点券、其余内容恰为一组独立价量方向时合并。"""
    if '\n' not in text:
        return None
    lines = [line.strip() for line in strip_broker_decor(text).splitlines() if line.strip()]
    if len(lines) not in (2, 3):
        return None
    joined = ' '.join(lines)
    code, _, name, spans = _extract_new_bond_from_line(joined)
    if not (code and name) or any(end > len(lines[0]) for _, end in spans):
        return None
    terms = joined
    for start, end in sorted(spans, reverse=True):
        terms = terms[:start] + ' ' + terms[end:]
    terms = re.sub(r'\(\s*\)', ' ', terms)
    terms, directions = re.subn(r'(?<![a-z])(?:bid|ofr|offer)(?![a-z])|买入|卖出|出|收|买|卖', ' ', terms, flags=re.I)
    terms, rates = re.subn(r'(?<![\d.])\d{1,2}\.\d+%?(?:行权|到期)?(?![\d.])', ' ', terms)
    if directions != 1 or rates != 1 or not re.fullmatch(r'\d{3,6}|\d+\s*(?:kw?|ed?|w|万|亿)', terms.strip(), re.I):
        return None
    quote, tail = _parse_single_quote_segment(joined, assume_market=True)
    if not quote or tail or not quote.get('volume_wan') or quote.get('yield_pct') is None:
        return None
    quote['evidence_text'] = text
    return quote


def _enrich_inquiry_bid_ofr_highlight(inq: dict) -> dict:
    """标准化询价单的双边盘口展示槽位与我方询价方向目标高亮标识。
    例如：我要收券（our_direction='bid'），我实际 bid 2.55，询对手 ofr 2.60 ->
         bid_yield_pct=2.55, ofr_yield_pct=2.60, highlighted_target_side='ofr', highlighted_target_yield_pct=2.60。
    此函数只映射已有方向和价量。新询价无任何方向证据时由归约器记录默认买入。
    """
    f = inq.get('fields')
    if not isinstance(f, dict):
        return inq
    our_dir = f.get('our_direction')
    if our_dir not in ('bid', 'ofr'):
        f['our_direction'] = None
        f['our_direction_cn'] = None
        f.setdefault('bid_yield_pct', None)
        f.setdefault('bid_volume_wan', None)
        f.setdefault('ofr_yield_pct', None)
        f.setdefault('ofr_volume_wan', None)
        f.setdefault('highlighted_target_side', None)
        f.setdefault('highlighted_target_yield_pct', None)
        for k in COUNTER_MARKET_FIELDS:
            f.setdefault(k, None)
        return inq
    f['our_direction'] = our_dir
    f['our_direction_cn'] = '买入(收券/Bid)' if our_dir == 'bid' else '卖出(出券/Ofr)'
    our_y = f.get('yield_pct')
    our_v = f.get('volume_wan')
    cnt_y = f.get('counter_yield_pct')
    cnt_v = f.get('counter_volume_wan')
    if our_dir == 'bid':
        f['bid_yield_pct'] = our_y
        f['bid_volume_wan'] = our_v
        f['ofr_yield_pct'] = cnt_y
        f['ofr_volume_wan'] = cnt_v
        f['highlighted_target_side'] = 'ofr'
        f['highlighted_target_yield_pct'] = cnt_y if cnt_y is not None else our_y
    else:
        f['ofr_yield_pct'] = our_y
        f['ofr_volume_wan'] = our_v
        f['bid_yield_pct'] = cnt_y
        f['bid_volume_wan'] = cnt_v
        f['highlighted_target_side'] = 'bid'
        f['highlighted_target_yield_pct'] = cnt_y if cnt_y is not None else our_y
    for k in COUNTER_MARKET_FIELDS:
        f.setdefault(k, None)
    return inq


# S9：询价上的「对手双边盘口」留痕。只作展示，任何时候都不写我方槽位，也不参与 counter_yield_pct/counter_volume_wan 的 K3 取值。
COUNTER_MARKET_FIELDS = (
    'counter_market_bid_yield_pct',
    'counter_market_bid_volume_wan',
    'counter_market_ofr_yield_pct',
    'counter_market_ofr_volume_wan',
    'counter_market_quote_side',
    'counter_market_quote_id',
    'counter_market_source_message_id',
    'counter_market_message_time',
    'counter_market_raw',
)


def _stamp_counter_market(inq: dict, quote_entity: dict | None, state: dict | None = None) -> bool:
    """把对手最近一次行情（received 方向的 quote）的双边价量记到询价上。我方发的行情（K1）一律不记。"""
    if not isinstance(inq, dict) or not isinstance(quote_entity, dict):
        return False
    if quote_entity.get('message_direction') != 'received':
        return False
    qf = quote_entity.get('fields') or {}
    if (
        not qf.get('market_prices')
        and qf.get('bid_yield_pct') is None
        and qf.get('ofr_yield_pct') is None
        and qf.get('bid_volume_wan') is None
        and qf.get('ofr_volume_wan') is None
    ):
        return False
    f = inq.setdefault('fields', {})
    before = tuple(f.get(k) for k in COUNTER_MARKET_FIELDS)
    f['counter_market_bid_yield_pct'] = qf.get('bid_yield_pct')
    f['counter_market_bid_volume_wan'] = qf.get('bid_volume_wan')
    f['counter_market_ofr_yield_pct'] = qf.get('ofr_yield_pct')
    f['counter_market_ofr_volume_wan'] = qf.get('ofr_volume_wan')
    f['counter_market_quote_side'] = qf.get('quote_side')
    if qf.get('market_prices'):
        f['counter_market_prices'] = copy.deepcopy(qf['market_prices'])
    else:
        f.pop('counter_market_prices', None)
    f['counter_market_quote_id'] = quote_entity.get('quote_id')
    f['counter_market_source_message_id'] = quote_entity.get('updated_message_id') or quote_entity.get('source_message_id')
    src_rec = ((state or {}).get('sources') or {}).get(str(f['counter_market_source_message_id'] or '')) or {}
    f['counter_market_message_time'] = src_rec.get('message_time')
    f['counter_market_raw'] = str(quote_entity.get('evidence_text') or '')[:200] or None
    return before != tuple(f.get(k) for k in COUNTER_MARKET_FIELDS)


def _stamp_counter_market_from_anchor(state: dict, inq: dict, anchor: dict | None) -> bool:
    """新开询价时，若该券最近一次行情是对手发的，把那次盘口带到询价上（只留痕）。"""
    if not isinstance(anchor, dict) or anchor.get('book_source') != 'received':
        return False
    qid = anchor.get('last_quote_id')
    if not qid:
        return False
    q = next((x for x in reversed(state.get('quotes') or []) if x.get('quote_id') == qid), None)
    return _stamp_counter_market(inq, q, state)


def _parse_fuzzy_inquiry_utterance(line: str, direction: str) -> dict | None:
    """识别不指定具体单券的品种/期限/评级宽口径模糊询盘（如 '二永有什么ofr吗'、'3Y内城投有啥推荐'、'有AAA存单出吗'）。"""
    s = line.strip()
    if not s or len(s) > 64:
        return None
    # 排除包含具体 6~9 位券码或明确单券简称的句子
    if re.search(r'\d{6,9}', s):
        return None
    matched_cat = None
    matched_cat_raw = None
    for kw, norm_cat in FUZZY_CATEGORY_ALIASES:
        if re.search(re.escape(kw), s, re.I):
            matched_cat = norm_cat
            matched_cat_raw = kw
            break
    has_broad_ask = bool(
        re.search(
            r'(?:有什么|有啥|有没有|哪只|哪些)\s*(?:ofr|offer|bid|出|收|好券|券|推荐|盘口)?'
            r'|(?:推点|推荐点|发点|看看有什么|有推荐的|求推)'
            r'|(?:有\s*(?:ofr|offer|bid|出)\s*[吗么?？])',
            s,
            re.I,
        )
    )
    if not has_broad_ask:
        return None
    # 若无品种词，必须是明确的宽泛寻券句式（如 "有什么ofr吗"、"有什么好券推荐吗"），不能误伤 "这个有出吗" / "27有出吗"
    if matched_cat is None:
        if re.search(r'这个|这只|那只|上面|刚才|\d', s):
            return None
        if not re.search(r'(?:有什么|有啥)\s*(?:ofr|offer|bid|好券|推荐)|推点(?:好券|券|ofr)', s, re.I):
            return None
        matched_cat = 'ALL'
        matched_cat_raw = '全品种'

    seeking_side = 'bid' if re.search(r'有(?:什么|啥)?\s*bid|收什么', s, re.I) else 'ofr'
    is_sent = (direction == 'sent')
    if is_sent:
        our_dir = 'bid' if seeking_side == 'ofr' else 'ofr'
    else:
        our_dir = 'ofr' if seeking_side == 'ofr' else 'bid'
    tenor_m = re.search(r'(\d+(?:\.\d+)?\s*[YDM年天](?:以?内|左右|以上|以下)?)', s, re.I)
    rating_m = re.search(r'(AAA|AA\+|AA-|AA)', s, re.I)
    return {
        'category': matched_cat,
        'category_raw': matched_cat_raw,
        'seeking_side': seeking_side,
        'our_direction': our_dir,
        'our_direction_cn': '买入(收券/Bid)' if our_dir == 'bid' else '卖出(出券/Ofr)',
        'tenor_filter': tenor_m.group(1).replace(' ', '') if tenor_m else None,
        'rating_filter': rating_m.group(1).upper() if rating_m else None,
        'query_text': s,
    }


def _get_active_fuzzy_inquiry(state: dict) -> dict | None:
    fid = state.get('active_fuzzy_inquiry_id')
    if not fid:
        return None
    for fz in reversed(state.get('fuzzy_inquiries', [])):
        if fz.get('fuzzy_inquiry_id') == fid and fz.get('status') not in ('cancelled', 'expired'):
            return fz
    return None


def _fuzzy_category_matches(fuzzy_cat: str | None, q_fields: dict) -> bool:
    if not fuzzy_cat or fuzzy_cat == 'ALL':
        return True
    b_cat = classify_bond_category(q_fields.get('bond_name'), q_fields.get('bond_code'))
    b_name = str(q_fields.get('bond_name') or '')
    if fuzzy_cat == '二永':
        return b_cat == '二永' or any(k in b_name for k in ('二级', '永续', 'TLAC'))
    if fuzzy_cat == 'CD':
        return b_cat == 'CD'
    if fuzzy_cat == 'MTN':
        return b_cat == 'MTN'
    if fuzzy_cat == 'PPN':
        return b_cat == 'PPN'
    if fuzzy_cat == 'SCP':
        return b_cat == 'SCP'
    if fuzzy_cat == '科创':
        return '科创' in b_name or bool(re.search(r'K\d', b_name))
    if fuzzy_cat in ('城投', 'CREDIT'):
        return b_cat in ('MTN', 'PPN', 'SCP', 'CREDIT')
    if fuzzy_cat == '商金':
        return '银行' in b_name and b_cat not in ('二永', 'CD')
    return True


def _link_inquiry_to_fuzzy_if_candidate(state: dict, inq: dict, bkey: str) -> str | None:
    """若新建具体单券询价命中的债券属于某笔活跃模糊询盘的候选报价池（或匹配当前模糊询盘品种），自动建立父子溯源关联。"""
    quotes_by_id = {q['quote_id']: q for q in state.get('quotes', [])}
    for fz in reversed(state.get('fuzzy_inquiries', [])):
        if fz.get('status') in ('cancelled', 'expired'):
            continue
        matched_cand_qid = None
        for cqid in reversed(fz.get('candidate_quote_ids', [])):
            cq = quotes_by_id.get(cqid)
            if cq and _bond_key(cq['fields'].get('bond_code'), cq['fields'].get('bond_name')) == bkey:
                matched_cand_qid = cqid
                break
        if matched_cand_qid or (
            fz.get('fuzzy_inquiry_id') == state.get('active_fuzzy_inquiry_id')
            and _fuzzy_category_matches(fz['fields'].get('category'), inq['fields'])
        ):
            fid = fz['fuzzy_inquiry_id']
            inq['parent_fuzzy_inquiry_id'] = fid
            inq['fields']['parent_fuzzy_inquiry_id'] = fid
            if matched_cand_qid and matched_cand_qid not in inq['related_quote_ids']:
                inq['related_quote_ids'].insert(0, matched_cand_qid)
                cq = quotes_by_id.get(matched_cand_qid)
                if cq:
                    our_d = inq['fields'].get('our_direction')
                    if our_d not in ('bid', 'ofr'):
                        cq_side = cq['fields'].get('quote_side')
                        our_d = 'bid' if cq_side == 'ofr' else ('ofr' if cq_side == 'bid' else None)
                    if our_d in ('bid', 'ofr'):
                        if inq['fields'].get('counter_yield_pct') is None:
                            inq['fields']['counter_yield_pct'] = cq['fields'].get('ofr_yield_pct') if our_d == 'bid' else cq['fields'].get('bid_yield_pct')
                        if inq['fields'].get('counter_volume_wan') is None:
                            inq['fields']['counter_volume_wan'] = cq['fields'].get('ofr_volume_wan') if our_d == 'bid' else cq['fields'].get('bid_volume_wan')
            if inq['inquiry_id'] not in fz.setdefault('derived_inquiry_ids', []):
                fz['derived_inquiry_ids'].append(inq['inquiry_id'])
            fz['status'] = 'selected'
            return fid
    return None


def _business_date(message: dict) -> str:
    d = _parse_beijing_date(message.get('message_time'))
    return d.isoformat() if d is not None else '1970-01-01'


def _message_epoch_hours(message_time: str | int | float | None) -> float | None:
    if message_time is None or isinstance(message_time, bool):
        return None
    if isinstance(message_time, (int, float)):
        ts = float(message_time)
        if not math.isfinite(ts) or abs(ts) > 1e17:
            return None
        if abs(ts) >= 1e14:
            ts /= 1e6
        elif abs(ts) >= 1e11:
            ts /= 1e3
        return ts / 3600.0
    s = str(message_time).strip()
    if not s:
        return None
    if re.fullmatch(r'\d+(?:\.\d+)?', s):
        return _message_epoch_hours(float(s))
    s = re.sub(r'^(\d{4})/(\d{1,2})/(\d{1,2})', r'\1-\2-\3', s)
    s = re.sub(r'[Zz]$', '+00:00', s)
    s = re.sub(r'([+-]\d{2})(\d{2})$', r'\1:\2', s)
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone(timedelta(hours=8)))
        return dt.timestamp() / 3600.0
    except (ValueError, OverflowError, OSError):
        return None


def _is_focus_closed(state: dict, inq: dict | None) -> bool:
    if not inq:
        return True
    return bool(
        inq.get('status') in ('filled', 'partial_filled', 'cancelled', 'expired')
        or inq.get('deal_locked')
        or _inquiry_has_deal(state, inq)
    )


def _pop_to_live(state: dict) -> str | None:
    by_id = {i['inquiry_id']: i for i in state.get('inquiries', [])}
    stack = state.setdefault('focus_inquiry_stack', [])
    while stack and (stack[-1] not in by_id or _is_focus_closed(state, by_id[stack[-1]])):
        stack.pop()
    return stack[-1] if stack else None


def _set_focus(state: dict, inq_id: str | None) -> None:
    """R8: 维护会话焦点栈；当置 None 或结案退栈时自动回切到上一只仍在谈的未结案询价。"""
    stack = [x for x in state.setdefault('focus_inquiry_stack', []) if x != inq_id]
    if inq_id:
        stack.append(inq_id)
    state['focus_inquiry_stack'] = stack[-12:]
    state['focus_inquiry_id'] = inq_id if inq_id else _pop_to_live(state)


_SPOT_IDLE_HOURS = 18.0


def _expire_stale_inquiries(state: dict, current_message: dict, max_idle_hours: float = _SPOT_IDLE_HOURS) -> None:
    """按北京时间自然日隔离协商，跨日只保留券身份，日内仍使用空闲期限。"""
    now_h = _message_epoch_hours(current_message.get('message_time'))
    day = _business_date(current_message)
    prior_day = state.get('business_date')
    next_day = bool(prior_day and '1970-01-01' < prior_day < day)
    if next_day:
        state.pop('conversation_focus', None)
        for quote in state.get('quotes', []):
            if quote.get('status') == 'active':
                quote['status'] = 'expired'
        for key, anchor in state.get('bond_anchors', {}).items():
            state['bond_anchors'][key] = {field: anchor[field] for field in (
                'bond_key', 'bond_code', 'bond_name', 'market', 'category', 'aliases',
            ) if field in anchor}
            state['bond_anchors'][key]['historical_identity'] = True
        state.update(business_date=day, focus_quote_turn=0, focus_quote_id=None,
                     recent_batch_quote_ids=[], recent_batch_inquiry_ids=[], recent_directed_quote_ids=[])
    if now_h is None and not next_day:
        return
    for inq in state.get('inquiries', []):
        if inq.get('status') in ('cancelled', 'filled', 'expired'):
            continue
        last_h = inq.get('updated_epoch_hours')
        if next_day or (now_h is not None and isinstance(last_h, (int, float)) and (now_h - last_h) > max_idle_hours):
            inq['status'] = 'expired'
            if state.get('focus_inquiry_id') == inq.get('inquiry_id'):
                _set_focus(state, None)


def validate_spot_message(message: dict) -> None:
    if not isinstance(message, dict):
        raise ValueError('MESSAGE_OBJECT_REQUIRED')
    for k in ('message_id', 'conversation_id', 'raw_text'):
        if k not in message or message[k] is None:
            raise ValueError(f'MISSING_REQUIRED_FIELD:{k}')
    if message.get('message_direction') not in ('sent', 'received', None):
        raise ValueError('INVALID_MESSAGE_DIRECTION')


def initial_spot_state(message: dict) -> dict:
    return {
        'schema_version': 'spot-bond-context-1.0',
        'conversation_id': str(message['conversation_id']),
        'source_account_id': str(message.get('source_account_id') or 'huaxia-spot-default'),
        'business_date': _business_date(message),
        'version': 0,
        'turn_seq': 0,
        'next_ids': {'quote': 1, 'inquiry': 1, 'fuzzy_inquiry': 1, 'amendment': 1, 'deal': 1},
        'seen_message_ids': [],
        'sources': {},
        'quotes': [],
        'inquiries': [],
        'fuzzy_inquiries': [],
        'deals': [],
        'bond_anchors': {},
        'message_quote_links': {},
        'recent_batch_quote_ids': [],
        'recent_batch_inquiry_ids': [],
        'recent_directed_quote_ids': [],
        'recent_directed_quote_turn': 0,
        'focus_inquiry_id': None,
        'focus_inquiry_stack': [],
        'focus_quote_id': None,
        'focus_quote_turn': 0,
        'active_fuzzy_inquiry_id': None,
        'issues': [],
    }


def load_spot_state(state_json: str | dict | None, message: dict) -> dict:
    if not state_json or state_json == '{}':
        return initial_spot_state(message)
    if isinstance(state_json, str):
        import json
        parsed = json.loads(state_json)
    else:
        parsed = copy.deepcopy(state_json)
    parsed = restore_workflow_object(parsed, 'state')
    if not isinstance(parsed, dict) or not parsed.get('conversation_id'):
        return initial_spot_state(message)
    if str(parsed['conversation_id']) != str(message['conversation_id']):
        return initial_spot_state(message)
    # 旧归档可能只有成交和它的父询价号。缺失计数器时不能重用仍被引用的编号。
    counters = parsed.get('next_ids')
    if not isinstance(counters, dict):
        counters = parsed['next_ids'] = {}
    for kind, prefix in (('inquiry', 'si'), ('deal', 'bd'), ('quote', 'sq'), ('amendment', 'sam'),
                         ('fuzzy_inquiry', 'sfi')):
        if isinstance(counters.get(kind), int) and counters[kind] > 0:
            continue
        ids = []
        for collection in ('quotes', 'inquiries', 'fuzzy_inquiries', 'deals'):
            for row in parsed.get(collection) or []:
                ids.append(row.get(kind + '_id'))
                if kind == 'amendment':
                    ids.append((row.get('last_revision') or {}).get('amendment_id'))
        ids.extend((parsed.get('booked_inquiries') or {}).keys())
        for links in (parsed.get('message_quote_links') or {}).values():
            ids.extend(links or ())
        pattern = re.compile(prefix + r'-[a-f0-9]{6,8}-(\d{1,15})')
        counters[kind] = 1 + max((int(m[1]) for k in ids if (m := pattern.fullmatch(str(k)))), default=0)
    for key, default in initial_spot_state(message).items():
        parsed.setdefault(key, default)
    for anc in (parsed.get('bond_anchors') or {}).values():
        if isinstance(anc, dict) and not anc.get('aliases') and (anc.get('bond_code') or anc.get('bond_name')):
            anc['aliases'] = _build_bond_aliases(anc.get('bond_name'), anc.get('bond_code'), anc.get('market'))
    return parsed


def _alloc_id(state: dict, kind: str, prefix: str) -> str:
    counters = state.setdefault('next_ids', {'quote': 1, 'inquiry': 1, 'amendment': 1, 'deal': 1})
    idx = int(counters.get(kind, 1))
    counters[kind] = idx + 1
    if kind == 'deal':
        # 成交单 ID 与询价单 ID 完全独立（前缀 bd- 与哈希盐均与 si- 不同）
        deal_hash = hashlib.sha1((str(state['conversation_id']) + '|spot_deal').encode('utf-8')).hexdigest()[:8]
        return f'bd-{deal_hash}-{idx:04d}'
    conv_hash = hashlib.sha1(str(state['conversation_id']).encode('utf-8')).hexdigest()[:6]
    return f'{prefix}-{conv_hash}-{idx:04d}'


def _bond_key(bond_code: str | None, bond_name: str | None) -> str:
    if bond_code:
        clean_code, _ = split_code_market(bond_code)
        return f'CODE:{clean_code}'
    clean_name = re.sub(r'\s+|\([^()]*\)|BC$', '', str(bond_name or '')).upper()
    return f'NAME:{clean_name}' if clean_name else 'UNKNOWN'


def _build_bond_aliases(bond_name: str | None, bond_code: str | None, market: str | None = None) -> list[str]:
    aliases = []
    if bond_code:
        c, inferred = split_code_market(bond_code)
        mkt = market or inferred
        aliases.append(c)
        if mkt:
            aliases.append(f'{c}.{mkt}')
    if not bond_name:
        return aliases
    raw_name = re.sub(r'\s+', '', bond_name)
    aliases.append(raw_name)
    no_paren = re.sub(r'\([^()]*\)', '', raw_name)
    if no_paren and no_paren not in aliases:
        aliases.append(no_paren)
    no_bc = re.sub(r'(?:BC|[A-C]|\d{2,3})$', '', no_paren)
    # 剥离前导年份如 23/24/25/26
    body = re.sub(r'^(?:19|2[0-6])', '', no_paren)
    if len(body) >= 2 and body not in GENERIC_BOND_STEMS:
        aliases.append(body)
    # 针对永续/二级资本债生成简称，如 "25农行永续债02BC" -> "农行永续", "农业银行永续", "农行二级"
    for b_short, b_long in BANK_SHORT_ALIASES.items():
        if b_short in body:
            if '永续' in body:
                aliases.extend([f'{b_short}永续', f'{b_long}永续', f'{b_short}永续债'])
            if '二级' in body:
                aliases.extend([f'{b_short}二级', f'{b_long}二级'])
    # 剥离品种后缀提取发行人词干（如 "23厦门国际二级资本债02" -> "厦门国际", "厦门"；"25青山湖MTN001" -> "青山湖", "青山"）
    stem = re.sub(
        r'(?:MTN|PPN|SCP|CP|CD|GN|TLAC非资本债|二级资本债|二级|永续债|永续|[KYDFCG])[0-9A-Za-z()（）]*$',
        '',
        body,
        flags=re.I,
    )
    stem = re.sub(r'\d+$', '', stem)
    if len(stem) >= 2 and stem not in GENERIC_BOND_STEMS:
        aliases.append(stem)
        if len(stem) >= 3:
            for trim_suffix in ('国际', '控股', '国资', '城投', '金控', '投资', '集团', '集', '实业', '发展', '银行', '农商行', '农商', '湖', '城建', '水力', '水电', '能源', '产业'):
                if stem.endswith(trim_suffix) and len(stem) - len(trim_suffix) >= 2:
                    short_stem = stem[: -len(trim_suffix)]
                    if short_stem not in GENERIC_BOND_STEMS:
                        aliases.append(short_stem)
    return list(dict.fromkeys(a for a in aliases if len(a) >= 2))


def _field_anchor_key(state: dict, fields: dict) -> str | None:
    return _find_anchor_key(state, fields.get('bond_code'), fields.get('bond_name'), fields.get('market'))


def _find_anchor_key(state: dict, bond_code: str | None, bond_name: str | None, market=None) -> str | None:
    anchors = state.get('bond_anchors', {})
    def compatible(anchor):
        return not market or not anchor.get('market') or anchor['market'] == market

    if bond_code:
        c, suffix = split_code_market(bond_code)
        if not market and '.' in bond_code:
            market = suffix
        direct = f'CODE:{c}'
        if direct in anchors and compatible(anchors[direct]):
            return direct
        for k, a in anchors.items():
            if a.get('bond_code') == c and compatible(a):
                return k
    if bond_name:
        norm_n = re.sub(r'\s+|\([^()]*\)|BC$', '', bond_name).upper()
        for k, a in anchors.items():
            if not compatible(a) or (bond_code and a.get('bond_code') and a['bond_code'] != c):
                continue
            an = re.sub(r'\s+|\([^()]*\)|BC$', '', str(a.get('bond_name') or '')).upper()
            if an and an == norm_n:
                return k
    return None


def _default_quote_fields(**overrides) -> dict:
    base = {
        'bond_code': None,
        'market': None,
        'bond_name': None,
        'tenor_raw': None,
        'exercise_flag': None,
        'quote_side': 'ofr',
        'bid_yield_pct': None,
        'ofr_yield_pct': None,
        'bid_volume_wan': None,
        'ofr_volume_wan': None,
        'bid_volume_parts_wan': [],
        'ofr_volume_parts_wan': [],
        'yield_pct': None,
        'volume_wan': None,
        'net_price': None,
        'full_price': None,
        'valuation_cnbd': None,
        'valuation_csi': None,
        'coupon_pct': None,
        'rating_raw': None,
        'settlement_raw': None,
        'delivery_date': None,
        'delivery_date_cn': None,
        'delivery_date_full_cn': None,
        'broker_raw': None,
        'price_notation': 'ABSOLUTE',
        'raw_price_token': None,
        'anchor_yield_pct': None,
        'tags': [],
    }
    base.update(overrides)
    return base


def _upsert_bond_anchor(
    state: dict,
    *,
    bond_code: str | None,
    market: str | None,
    bond_name: str | None,
    tenor_raw: str | None = None,
    exercise_flag: str | None = None,
    quote_side: str | None = None,
    bid_yield_pct: float | None = None,
    ofr_yield_pct: float | None = None,
    valuation_cnbd: float | None = None,
    last_yield_pct: float | None = None,
    bid_volume_wan: float | None = None,
    ofr_volume_wan: float | None = None,
    net_price: float | None = None,
    full_price: float | None = None,
    book_source: str | None = None,
    quote_id: str | None = None,
    replace_price_form: bool = False,
    inquiry_id: str | None = None,
    message_id: str | None = None,
) -> dict:
    anchors = state.setdefault('bond_anchors', {})
    clean_code, inferred_mkt = split_code_market(bond_code) if bond_code else (None, None)
    mkt = market or inferred_mkt
    existing_key = _find_anchor_key(state, bond_code, bond_name, mkt)
    # 沿用首个市场的历史键。只有明确异市场同码时才为第二只券分配独立锚点。
    new_key = _bond_key(clean_code, bond_name)
    if mkt and new_key in anchors and anchors[new_key].get('market') not in (None, mkt):
        new_key = f'{new_key}.{mkt}'
    if existing_key and clean_code and existing_key.startswith('NAME:'):
        # 升级主键为 CODE:xxx
        old = anchors.pop(existing_key)
        key = new_key
        old['bond_key'] = key
        anchors[key] = old
    else:
        key = existing_key or new_key

    rec = anchors.setdefault(
        key,
        {
            'bond_key': key,
            'bond_code': clean_code,
            'market': mkt,
            'bond_name': bond_name,
            'category': classify_bond_category(bond_name, clean_code),
            'aliases': [],
            'tenor_raw': tenor_raw,
            'exercise_flag': exercise_flag,
            'bid_yield_pct': None,
            'ofr_yield_pct': None,
            'valuation_cnbd': None,
            'last_yield_pct': None,
            'bid_volume_wan': None,
            'ofr_volume_wan': None,
            'net_price': None,
            'full_price': None,
            'book_source': None,
            'last_quote_id': None,
            'last_inquiry_id': None,
            'updated_message_id': None,
            'turn_seq': 0,
        },
    )
    if clean_code and not rec.get('bond_code'):
        rec['bond_code'] = clean_code
    if mkt and not rec.get('market'):
        rec['market'] = mkt
    if bond_name and (not rec.get('bond_name') or len(bond_name) > len(str(rec.get('bond_name')))):
        rec['bond_name'] = bond_name
    rec['category'] = classify_bond_category(rec.get('bond_name'), rec.get('bond_code'))
    rec['aliases'] = _build_bond_aliases(rec.get('bond_name'), rec.get('bond_code'), rec.get('market'))
    if inquiry_id or quote_id or last_yield_pct is not None:
        rec.pop('info_source_id', None)
        rec.pop('historical_identity', None)
    if tenor_raw:
        rec['tenor_raw'] = tenor_raw
    if exercise_flag:
        rec['exercise_flag'] = exercise_flag
    if valuation_cnbd is not None:
        rec['valuation_cnbd'] = valuation_cnbd
    # 更换净价、全价或元价时清除上次价型，普通行情不改变既有询价锚点规则。
    if net_price is not None or replace_price_form:
        rec['net_price'] = net_price
    if full_price is not None or replace_price_form:
        rec['full_price'] = full_price
    if book_source in ('sent', 'received'):
        rec['book_source'] = book_source
    if quote_side in ('bid', 'ofr', 'bilateral'):
        rec['bid_yield_pct'] = bid_yield_pct
        rec['ofr_yield_pct'] = ofr_yield_pct
        rec['bid_volume_wan'] = bid_volume_wan
        rec['ofr_volume_wan'] = ofr_volume_wan
        if last_yield_pct is not None:
            rec['last_yield_pct'] = last_yield_pct
        elif ofr_yield_pct is not None:
            rec['last_yield_pct'] = ofr_yield_pct
        elif bid_yield_pct is not None:
            rec['last_yield_pct'] = bid_yield_pct
        else:
            rec['last_yield_pct'] = valuation_cnbd if valuation_cnbd is not None else rec.get('valuation_cnbd')
    else:
        if bid_yield_pct is not None:
            rec['bid_yield_pct'] = bid_yield_pct
        if ofr_yield_pct is not None:
            rec['ofr_yield_pct'] = ofr_yield_pct
        if last_yield_pct is not None:
            rec['last_yield_pct'] = last_yield_pct
        elif ofr_yield_pct is not None:
            rec['last_yield_pct'] = ofr_yield_pct
        elif bid_yield_pct is not None:
            rec['last_yield_pct'] = bid_yield_pct
        elif valuation_cnbd is not None and rec.get('last_yield_pct') is None:
            rec['last_yield_pct'] = valuation_cnbd
        if bid_volume_wan is not None:
            rec['bid_volume_wan'] = bid_volume_wan
        if ofr_volume_wan is not None:
            rec['ofr_volume_wan'] = ofr_volume_wan
    if quote_id:
        rec['last_quote_id'] = quote_id
        if ofr_yield_pct is not None or quote_side in ('bid', 'ofr', 'bilateral'):
            rec['latest_quote_ofr_pct'] = ofr_yield_pct
        if bid_yield_pct is not None or quote_side in ('bid', 'ofr', 'bilateral'):
            rec['latest_quote_bid_pct'] = bid_yield_pct
        q_latest_y = (
            last_yield_pct
            if last_yield_pct is not None
            else (ofr_yield_pct if ofr_yield_pct is not None else bid_yield_pct)
        )
        if q_latest_y is not None or replace_price_form:
            rec['latest_quote_yield_pct'] = q_latest_y
    if inquiry_id:
        rec['last_inquiry_id'] = inquiry_id
    if message_id:
        rec['updated_message_id'] = message_id
    rec['turn_seq'] = state.get('turn_seq', 0)
    return rec


def _im_parties(message: dict) -> dict:
    im = message.get('im')
    return im if isinstance(im, dict) and im.get('self_id') and im.get('peer_id') else {}


def _ticket_institutions(message: dict) -> dict:
    """会话联系人和实际交易机构分开。只有机构列缺失时才尝试用对手名称匹配。"""
    return {
        'counterparty_institution': message.get('counterparty_institution') or message.get('counterparty_name'),
        'our_institution': message.get('our_institution'),
    }


def _dialog_parties(message: dict) -> dict[str, str]:
    """只比较两轮都明确给出的身份。对手类型是业务属性，不能作为不同人的证据。群聊允许多外部发言人不锁定单一对手。"""
    if message.get('conversation_type') == 'group':
        identity = {key: message.get(key) for key in ('session_id', 'source_account_id')}
        return {
            key: hashlib.sha256(value.encode()).hexdigest()[:24]
            for key, raw in identity.items() if (value := str(raw or '').strip())
        }
    im = _im_parties(message)
    if im:
        # 同一私聊的发送方向可能仅有目标账号，接收方向却带昵称。稳定账号优先。
        identity = {
            'source_account_id': im['self_id'], 'counterparty_id': im['peer_id'],
            'session_id': message.get('session_id'), 'counterparty_institution': message.get('counterparty_institution'),
            'collector_id': im.get('collector_id'), 'message_type': im.get('message_type'),
        }
    else:
        identity = {key: message.get(key) for key in (
            'session_id', 'source_account_id', 'our_trader_name', 'counterparty_id',
            'counterparty_name', 'counterparty_institution',
        )}
        sender = message.get('sender_name')
        if (message.get('message_direction') == 'received' and sender and identity['counterparty_name']
                and sender != identity['counterparty_name'] and not message.get('reply_to_message_id')
                and not message.get('reply_reference') and not message.get('target_quote_id')):
            # 标准成交单可同时存在发单人和单内交易对手，后者不等于会话发言人。
            tickets, tail = parse_deal_tickets(
                norm_spot_text(message.get('raw_text') or ''),
                message_direction=message.get('message_direction'),
                identity_profile=extract_identity_profile(message),
                **_ticket_institutions(message),
            )
            if tickets and not tail.strip() and all(
                    t.get('bond_code') and t.get('our_direction') and t.get('volume_wan')
                    and t.get('counterparty_name') and any(t.get(k) is not None for k in ('yield_pct', 'net_price', 'full_price'))
                    for t in tickets):
                identity['counterparty_name'] = sender
    return {
        key: hashlib.sha256(value.encode()).hexdigest()[:24]
        for key, raw in identity.items() if (value := str(raw or '').strip())
    }


def _dialog_signature(message: dict) -> str:
    """同一聊天内仍可能切换账号或对手。只保存参与方指纹，不复制姓名。"""
    identity = [_dialog_parties(message), message.get('counterparty_type'), message.get('conversation_id')]
    return hashlib.sha256(json.dumps(identity, ensure_ascii=False, sort_keys=True).encode()).hexdigest()[:24]


def _party_conflict(state: dict, message: dict) -> bool:
    previous = state.get('dialog_parties') or {}
    if not previous:
        return False
    return any(key in previous and previous[key] != value for key, value in _dialog_parties(message).items())


def _same_recent_dialog(source, message, *, allow_undated=False):
    if (source.get('withdrawn') or source.get('dialog_signature') != _dialog_signature(message)
            or _business_date(source) != _business_date(message)):
        return False
    if (source.get('message_direction') == message.get('message_direction')
            and source.get('sender_id') != message.get('sender_id')):
        return False
    # 有些连续导入消息整段无时间，仍有明确先后次序。仅标的指代允许使用该顺序。
    if allow_undated and not (source.get('message_time') or message.get('message_time')):
        return True
    start = _message_epoch_hours(source.get('message_time'))
    end = _message_epoch_hours(message.get('message_time'))
    return start is not None and end is not None and 0 <= round((end - start) * 3600, 6) <= 300


def _recent_bond_sources(state, message):
    """只跨过紧挨着且未关联业务的对方应答。其他语句打断隐含的点价指代。"""
    recent = state['seen_message_ids'][:-1]
    sources = state['sources']
    if recent:
        previous = sources.get(recent[-1]) or {}
        if previous.get('unlinked_ack') and _same_recent_dialog(previous, message, allow_undated=True):
            recent = recent[:-1]
    return recent


def _intervening_comment(state, message, source_id):
    """有方向和数字的独立续报可跨一条紧邻的中性对方插话。单独点价不可跨越。"""
    mids = state['seen_message_ids']
    if (len(mids) < 3 or mids[-3] != source_id or message.get('message_direction') != 'sent'
            or not re.search(r'\d', message.get('raw_text') or '')
            or not _detect_direction(message.get('raw_text') or '', 'sent')[0]):
        return False
    comment = state['sources'].get(mids[-2]) or {}
    if not comment.get('unlinked_comment') or not _same_recent_dialog(comment, message):
        return False
    start = _message_epoch_hours(state['sources'][source_id].get('message_time'))
    middle = _message_epoch_hours(comment.get('message_time'))
    end = _message_epoch_hours(message.get('message_time'))
    return start is not None and start <= middle <= end and round((end - start) * 3600, 6) <= 10


def _short_neutral_reply(state, source):
    """只允许极短的无业务信息插话。疑问、数量、撤回、等待和另起话题均切断续价。"""
    text = _strip_confirm_decor(_ack_core(source['raw_text']))
    if not re.fullmatch(r'[\u4e00-\u9fff]{1,3}', text):
        return False
    return not (
        ACK_CTX_NEGATION_RE.search(text) or QUESTION_MARKER_RE.search(text)
        or CONDITIONAL_RE.search(text) or _source_bond_keys(state, source['message_id'], source)
        or re.search(r'等|稍|改|问|换|取消|走了|另|停|明天|待|回头|再说|完|光|剩|余|无|否|过期|结束|算了'
                     r'|吗|么|呢|几|多|少|何|谁|怎么|为何|请|查|文件|开会|电话|发错|错了'
                     r'|钱|资|金|回购|拆借|票|存单|成交|券|价|量|利率|交易|挂|卖|买|出|拿|收|退|盘|户|仓'
                     r'|有|缓|休|假|忙|事|吃|差|病|会|联系|发|说|话|客户|同事|转|能否|可还|稍后', text)
    )


def _remember_sent_bonds(state: dict, message: dict, rows: list[dict]) -> list[dict]:
    """本方贴出的行情只登记标的。保留旧交易锚点的原价、来源与时序。"""
    mentions = {}
    for row in rows:
        code, suffix = split_code_market(str(row.get('bond_code') or ''))
        name = row.get('bond_name')
        if not (code or name):
            continue
        market = row.get('market') or suffix
        key = _find_anchor_key(state, code, name, market)
        anchor = state['bond_anchors'].get(key)
        is_new = not anchor
        if not anchor or (code and not anchor.get('bond_code')):
            anchor = _upsert_bond_anchor(state, bond_code=code, market=market, bond_name=name)
        if is_new or anchor.get('info_source_id'):
            anchor['info_source_id'] = message['message_id']
        if not name and (not market or anchor.get('market') in (None, market)):
            name = anchor.get('bond_name')
        key = (code, market, name)
        mentions[key] = {'bond_code': code, 'market': market, 'bond_name': name}
    if mentions:
        source = state['sources'][message['message_id']]
        source['dialog_signature'] = _dialog_signature(message)
        source['bond_info_size'] = len(source['raw_text'])
        state['focus_bond_info'] = {
            'message_id': message['message_id'], 'turn_seq': state['turn_seq'],
            'bonds': list(mentions.values()),
        }
    return list(mentions.values())


def _sent_bond_anchor(state: dict, message: dict) -> dict | None:
    """给另一条明确指令提供券身份，不把转发内容登记为可供成交的对手盘口。"""
    focus = state.get('focus_bond_info') or {}
    source_id = focus.get('message_id')
    source = (state.get('sources') or {}).get(source_id)
    if not source or source.get('withdrawn') or len(focus.get('bonds') or []) != 1:
        return None
    if source_id != message['message_id'] and (
            not source.get('bond_info_only') or not _same_recent_dialog(source, message, allow_undated=True)
            or (_recent_bond_sources(state, message)[-1:] != [source_id]
                and not _intervening_comment(state, message, source_id))):
        return None
    bond = focus['bonds'][0]
    code, name = bond.get('bond_code'), bond.get('bond_name')
    return {**bond, 'bond_key': _bond_key(code, name), 'aliases': _build_bond_aliases(name, code, bond.get('market')),
            'mention_source': source_id}


def _complete_mention_rows(source):
    """状态已压缩、原文不完整时，不能把残留的前半行当作唯一档。"""
    raw = source.get('raw_text') or ''
    if (source.get('withdrawn') or source.get('message_direction') != 'sent'
            or source.get('bond_info_size') != len(raw)):
        return []
    return parse_market_quotes(norm_spot_text(raw))[0]


def _mentioned_terms(state: dict, anchor: dict | None) -> dict | None:
    """出现独立指令时再读被指代的原行。重复档不选择首档，也不从别的券借条件。"""
    source = (state.get('sources') or {}).get((anchor or {}).get('mention_source')) or {}
    rows = _complete_mention_rows(source)
    selected = [r for r in rows if _bond_key(r.get('bond_code'), r.get('bond_name')) == anchor['bond_key']
                and not (r.get('market') and anchor.get('market') and r['market'] != anchor['market'])]
    return selected[0] if len(selected) == 1 else None


def _mention_price(state: dict, anchor: dict | None, direction: str | None) -> float | None:
    """本方随后明确给出尾数或点价时，仅为该指令解读参考收益率。"""
    row = _mentioned_terms(state, anchor)
    if not row:
        return None
    side = 'bid' if direction == 'ofr' else 'ofr'
    value = row.get(side + '_yield_pct')
    return row.get('yield_pct') if value is None else value


def _availability_anchor(state, message, inquiry, anchor, refs):
    """询问某价是否有券，发言人要买。只取该笔仍有效的价格，转发本身不授权承量。"""
    if message.get('conversation_type') == 'group' or message.get('source_text_complete') is False:
        return None
    sent = message.get('message_direction') == 'sent'
    side = 'bid' if sent else 'ofr'
    if inquiry:
        f = inquiry['fields']
        if (_is_focus_closed(state, inquiry) or not _inquiry_on_message_day(state, inquiry, message)
                or inquiry.get('status') not in ('inquiring', 'negotiating')
                or not (f.get('bond_code') or f.get('bond_name'))
                or f.get('our_direction') not in (None, side) and f.get('our_direction_source') != 'default_bid'
                or not sent and inquiry.get('counterparty_sender_id') not in (None, message.get('sender_id'))):
            return None
    source_id = (anchor or {}).get('mention_source')
    if source_id:
        source = state['sources'].get(source_id) or {}
        if not _same_recent_dialog(source, message, allow_undated=True):
            return None
        quote = _mentioned_terms(state, anchor) or {}
    elif inquiry:
        candidates = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)
                      and (not refs or _lot_is_referenced(i, refs))]
        if len(candidates) != 1:
            return None
        return f.get('counter_yield_pct' if sent else 'yield_pct') or f.get('yield_pct' if sent else 'counter_yield_pct')
    elif anchor and anchor.get('last_quote_id'):
        active = [q for q in state['quotes'] if q.get('status') == 'active' and (not refs or _lot_is_referenced(q, refs))]
        if (len(active) != 1 or active[0]['quote_id'] != anchor['last_quote_id']
                or active[0]['quote_id'] in _closed_quote_ids(state)):
            return None
        quote = active[0]['fields']
    else:
        return None
    leg = (quote.get('market_prices') or {}).get('ofr') or {}
    if not leg.get('risk') and leg.get('kind') in (None, 'Y'):
        return quote.get('ofr_yield_pct')
    return None


def _take_size_from_mention(state, message, anchor, inquiry, text, size):
    """本方在转发完整盘口后明确点量，只给同券的未定价买入询价补入本方接受价格。"""
    source_id = (anchor or {}).get('mention_source')
    fields = inquiry['fields']
    if (not source_id or not size or size <= 0 or source_id == message['message_id']
            or message.get('conversation_type') == 'group' or not inquiry.get('created_by_our')
            or fields.get('our_direction') not in (None, 'bid') or fields.get('filled_volume_wan')
            or any(fields.get(k) is not None for k in ('yield_pct', 'net_price', 'full_price',
                   'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan'))
            or not re.fullmatch(r'(?:我|那我)?(?:点|给我|要)\s*\d+(?:\.\d+)?\s*(?:千?万|亿|kw?|w|e)?[了吧哈啦呀!！~～。]*',
                                text.strip(), re.I)
            or not _same_recent_dialog(state['sources'].get(source_id) or {}, message)
            or _is_focus_closed(state, inquiry) or not _matches_anchor(inquiry, anchor)):
        return None
    terms = _mentioned_terms(state, anchor)
    if not terms or terms.get('ofr_yield_pct') is None or (terms.get('ofr_volume_wan') or 0) < size:
        return None
    leg = (terms.get('market_prices') or {}).get('ofr') or {}
    if leg.get('risk') or leg.get('kind') not in (None, 'Y'):
        return None
    return terms['ofr_yield_pct']


def _mentioned_order(source_id, row):
    """只有新的承接指令才能使用。保留来源标识，不分配行情编号或写入对手盘口。"""
    return {'mention_source': source_id, 'fields': row, 'market_volume_only_side': row.get('_single_tail_side')}


def _priced_mention_volume(state, message, anchor, terms, direction, price):
    """本方紧接转发，同价明确指这一只要，唯一可用卖量只进入新询价。"""
    if (direction not in (None, 'bid') or price is None or message.get('conversation_type') == 'group'
            or message.get('source_text_complete') is False or terms.get('quote_side') != 'bilateral'
            or terms.get('side_source') != 'structure' or terms.get('bid_volume_wan')
            or terms.get('volume_lots') or (terms.get('ofr_volume_wan') or 0) <= 0
            or not _num_close(terms.get('ofr_yield_pct'), price)):
        return None
    leg = (terms.get('market_prices') or {}).get('ofr') or {}
    source_id = anchor['mention_source']
    source = state['sources'].get(source_id) or {}
    if (leg.get('risk') or leg.get('kind') not in (None, 'Y')
            or state['seen_message_ids'][-2:-1] != [source_id] or not source.get('bond_info_only')
            or source.get('source_text_complete') is False or not _same_recent_dialog(source, message)
            or len((state.get('focus_bond_info') or {}).get('bonds') or []) != 1):
        return None
    text = re.sub(r'[ \t　]+', '', message['raw_text'])
    # 限定为完整的单数指代、点价和主动承接。不能从询问、第三方转述或附加条件中截一段。
    willingness = r'(?:我方|我)?(?:也|还|再|就)?(?:可以|能|可|愿意|想)?'
    action = re.fullmatch(
        r'(?:我方|我)?(?:这|那)(?:个|只|支|张|笔|单|档)(?:债券|债|券)?'
        + willingness + r'(?:按|在|照|以)?(\d{2,4}|\d{1,2}\.\d+%?)'
        + willingness + r'(?:直接|确定|全)?(?:要|点|拿|收)[!！。~～]*', text)
    if not action or _our_deal_word_direction(text) != 'bid':
        return None
    token = action[1]
    quoted = float(token.rstrip('%')) if '.' in token else resolve_shorthand_yield(token, price)
    return terms['ofr_volume_wan'] if _num_close(quoted, price) else None


def _anchor_reference_yield(anchor: dict | None, prefer_side: str | None = None) -> float | None:
    """所有尾数小数计算优先基于当前涉及债券文中贴入的最新行情里的价格计算。"""
    if not anchor:
        return None
    if prefer_side == 'bid':
        for k in ('latest_quote_ofr_pct', 'ofr_yield_pct', 'latest_quote_yield_pct', 'latest_quote_bid_pct', 'bid_yield_pct', 'last_yield_pct', 'valuation_cnbd'):
            if anchor.get(k) is not None:
                return anchor[k]
    if prefer_side == 'ofr':
        for k in ('latest_quote_bid_pct', 'bid_yield_pct', 'latest_quote_yield_pct', 'latest_quote_ofr_pct', 'ofr_yield_pct', 'last_yield_pct', 'valuation_cnbd'):
            if anchor.get(k) is not None:
                return anchor[k]
    for k in ('latest_quote_yield_pct', 'latest_quote_ofr_pct', 'latest_quote_bid_pct', 'ofr_yield_pct', 'bid_yield_pct', 'last_yield_pct', 'valuation_cnbd'):
        if anchor.get(k) is not None:
            return anchor[k]
    return None


def _link_message_entity(state: dict, message_id: str, entity_id: str) -> None:
    links = state.setdefault('message_quote_links', {})
    arr = links.setdefault(message_id, [])
    if entity_id not in arr:
        arr.append(entity_id)


def _cancel_active_quote(state, quote, mid, quote_results, target_quote_ids):
    quote['status'] = 'cancelled'
    quote['version'] += 1
    quote['updated_message_id'] = mid
    qid = quote['quote_id']
    for order in state['inquiries']:
        if _is_focus_closed(state,order):
            continue
        f = order['fields']
        if (f.get('counter_market_quote_id') == qid or not f.get('counter_market_quote_id')
                and order.get('related_quote_ids') == [qid]):
            order['source_withdrawn'] = qid
    if state.get('focus_quote_id') == qid:
        state['focus_quote_id'] = None
    quote_results.append(copy.deepcopy(quote))
    target_quote_ids.append(qid)
    _link_message_entity(state, mid, qid)


def _active_inquiries(state: dict) -> list[dict]:
    return [
        inq for inq in state.get('inquiries', [])
        if inq.get('status') not in ('cancelled', 'filled', 'expired')
    ]


def _match_anchors_subset_in_text(anchors: list[dict], text: str) -> tuple[list[dict], list[tuple[int, int]]]:
    """在指定债券锚点子集中匹配显式提及的券码、券名或简称；完全相同区间(idx, end)的同别名多券允许并列返回。"""
    if not anchors:
        return [], []
    matched = []
    spans = []

    alias_entries = []
    for a in anchors:
        for al in (a.get('aliases') or _build_bond_aliases(a.get('bond_name'), a.get('bond_code'), a.get('market'))):
            alias_entries.append((len(al), a.get('turn_seq', 0), al, a))
    alias_entries.sort(key=lambda x: (-x[0], -x[1]))

    occupied = [False] * len(text)
    names = list(_bond_name_matches(text, NEW_BOND_NAME_RE))
    exact_spans: set[tuple[int, int]] = set()
    seen_keys = set()
    for _, _, al, anchor in alias_entries:
        idx = text.find(al)
        if idx < 0:
            continue
        # 升级前保存的别名可能按数字前缀猜了市场，不能遮掉本句明确写出的不同市场。
        if anchor.get('market') and '.' in al:
            code_token = BOND_CODE_FULL_RE.fullmatch(al)
            if code_token and code_token[2].upper() != anchor['market']:
                continue
        if al.isdigit():
            if (idx > 0 and text[idx - 1] in '0123456789.') or (
                idx + len(al) < len(text) and text[idx + len(al)] in '0123456789.'
            ):
                continue
        end = idx + len(al)
        # 完整券名优先。不能先拿发行人或旧期次占掉一截，再把剩余的分层当价量。
        if any(m.start() <= idx and end <= m.end() and m.end() - m.start() > len(al)
               and not any(w in m[0] for w in NEW_BOND_NAME_STOPWORDS) for m in names):
            continue
        span = (idx, end)
        if span in exact_spans:
            if anchor['bond_key'] not in seen_keys:
                seen_keys.add(anchor['bond_key'])
                matched.append(anchor)
            continue
        if any(occupied[idx:end]):
            continue
        for i in range(idx, end):
            occupied[i] = True
        exact_spans.add(span)
        spans.append(span)
        if anchor['bond_key'] not in seen_keys:
            seen_keys.add(anchor['bond_key'])
            matched.append(anchor)

    if not matched and '银行的' in text:
        bank_anchors = [
            a for a in sorted(anchors, key=lambda x: -x.get('turn_seq', 0))
            if '银行' in str(a.get('bond_name') or '') or a.get('category') in ('二永', 'CD')
        ]
        if bank_anchors:
            matched.append(bank_anchors[0])
            pos = text.find('银行的')
            spans.append((pos, pos + 3))

    return matched, spans


def _match_explicit_bonds_in_text(state: dict, text: str) -> tuple[list[dict], list[tuple[int, int]]]:
    """在会话已知债券池中匹配显式提及的券码、券名或简称（L1_EXPLICIT_BOND）。"""
    anchors = list(state.get('bond_anchors', {}).values())
    return _match_anchors_subset_in_text(anchors, text)


def _single_name_evidence(text):
    """仅限整句补名，独立价量、批量、回单及询问继续进入原业务路径。"""
    value = strip_broker_decor(text).strip(' \t，,。!！~～')
    if not value or '\n' in value:
        return None
    corrected = re.match(r'^(?:券名|简称)?(?:更正为?|改为|应为|写错了)[\s:：,，]*', value)
    if corrected:
        value = value[corrected.end():]
    code, market, name, spans = _extract_new_bond_from_line(value)
    if not name:
        return None
    for start, end in sorted(spans, reverse=True):
        value = value[:start] + ' ' + value[end:]
    if re.search(r'[^\s(),，]', value):
        return None
    return {'bond_code': code, 'market': market, 'bond_name': name, 'corrected': bool(corrected)}


_BOND_IDENTITY_CHANGE = re.compile(
    r'^(?:这笔|该笔|刚才的?|请|把|将|\s)*(?:(?:债券|券名|简称|券码|债券代码|标的)\s*'
    r'(?:更正|修改|改|换|补充|补齐|应)(?:为|成|到|是)?|(?:更正|修改|改|换|补充|补齐|补)'
    r'(?:债券代码|券名|简称|券码|债券|标的)(?:为|成|到|是)?)\s*[:：]?\s*'
)


def _complete_order_name(state, message, reference, text):
    """更换标的不能搬移原报价。仅补齐同券在谈记录，其他情况由调用方拦停待核。"""
    change = _BOND_IDENTITY_CHANGE.match(text)
    evidence = _single_name_evidence(text[change.end():] if change else text)
    if not change and not (evidence and message.get('message_direction') == 'sent'
                           and (reference.get('has_reference') or message.get('target_quote_id'))):
        return None
    if (message.get('conversation_type') == 'group' or reference.get('diverged')
            or _reply_deals(state, message)):
        return False
    refs = _lot_reference_ids(message, reference)
    candidates = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)
                  and _inquiry_on_message_day(state, i, message)
                  and (not (reference.get('has_reference') or refs) or _lot_is_referenced(i, refs))]
    if not evidence or len(candidates) != 1 or CONDITIONAL_RE.search(text) or _AMEND_REFUSAL.search(text):
        return False
    order = candidates[0]
    f = order['fields']
    code, market, name = (evidence[k] for k in ('bond_code', 'market', 'bond_name'))
    old = f.get('bond_name')
    same_code = code and code == f.get('bond_code')
    if ((code and f.get('bond_code') and not same_code)
            or (market and f.get('market') and market != f['market'])
            or _bond_identity_conflict(old, name)
            or not ((same_code and not old) or _bond_name_extension(old, name)
                    or (code and old == name)
                    or (not old and change and '补' in change[0]))):
        return False
    mid = message['message_id']
    f.update(bond_name=name, bond_code=code or f.get('bond_code'), market=market or f.get('market'))
    order['name_source_message_id'] = mid
    order.setdefault('source_message_ids', []).append(mid)
    _link_message_entity(state, mid, order['inquiry_id'])
    _upsert_bond_anchor(state, bond_code=f['bond_code'], market=f['market'], bond_name=name,
                        inquiry_id=order['inquiry_id'], message_id=mid)
    return order


def _complete_counter_bond(state, message, reference, evidence):
    """同一发言方紧随唯一标的补名，保留原报价时间、原价量及旧消息快照。"""
    recent = state['seen_message_ids'][:-1]
    if not recent or message.get('conversation_type') == 'group':
        return None, []
    previous = state['sources'].get(recent[-1]) or {}
    if (previous.get('withdrawn') or previous.get('message_direction') != 'received'
            or previous.get('sender_id') != message.get('sender_id')
            or _business_date(previous) != _business_date(message)):
        return None, []
    rows = [q for q in state['quotes'] if q.get('updated_message_id') == recent[-1]
            and q.get('message_direction') == 'received' and q.get('sender_id') == message.get('sender_id')]
    if len(rows) != 1:
        return None, []
    quote = rows[0]
    qid, fields = quote['quote_id'], quote['fields']
    refs = _lot_reference_ids(message, reference)
    if (quote.get('status') != 'active' or qid in _closed_quote_ids(state)
            or ((reference.get('has_reference') or refs) and qid not in refs)):
        return None, []
    code = evidence['bond_code'] or fields.get('bond_code')
    market = evidence['market'] or fields.get('market')
    name, old = evidence['bond_name'], fields.get('bond_name')
    same_code = bool(code and code == fields.get('bond_code') == evidence['bond_code'])
    if ((code and fields.get('bond_code') and code != fields['bond_code'])
            or (market and fields.get('market') and market != fields['market'])
            or _bond_identity_conflict(old, name) or old == name
            or not (_bond_name_extension(old, name) or same_code or evidence['corrected'])):
        return None, []
    old_key = _field_anchor_key(state, fields)
    new_key = _find_anchor_key(state, code, name, market)
    anchor = state['bond_anchors'].get(old_key)
    if not anchor or anchor.get('last_quote_id') != qid or new_key not in (None, old_key):
        return None, []
    linked = [i for i in state['inquiries'] if qid in i.get('related_quote_ids', ())
              and _matches_anchor(i, anchor) and not _is_focus_closed(state, i)]
    if len(linked) > 1:
        return None, []
    mid = message['message_id']
    if old_key.startswith('NAME:'):
        del state['bond_anchors'][old_key]
        anchor['bond_key'] = _bond_key(code, name)
        state['bond_anchors'][anchor['bond_key']] = anchor
    anchor.update(bond_code=code, market=market, bond_name=name,
                  category=classify_bond_category(name, code), aliases=_build_bond_aliases(name, code, market))
    for row in [quote, *linked]:
        row['fields'].update(bond_name=name, bond_code=code, market=market)
        row['name_source_message_id'] = mid
        row.setdefault('source_message_ids', []).append(mid)
        _link_message_entity(state, mid, row.get('inquiry_id') or qid)
    return quote, linked


def _extract_new_bond_from_line(line: str) -> tuple[str | None, str | None, str | None, list[tuple[int, int]]]:
    """从单句询价中提取全新出现的债券代码与债券简称（尚未在 bond_anchors 中注册时使用）。"""
    spans = []
    bond_code, market = None, None
    cm = BOND_CODE_FULL_RE.search(line)
    if not cm:
        cm = re.search(r'(?<![0-9.])(\d{6,9})(?=\s+[\dA-Za-z\u4e00-\u9fff]{2,})', line)
    if cm:
        bond_code, market = split_code_market(cm.group(0))
        spans.append(cm.span())

    work = list(line)
    for a, b in spans:
        for i in range(a, b):
            work[i] = ' '
    work_s = ''.join(work)

    # 支持括号包代码的格式如 "25沪临Y2 (258388.SH)"、"24荆交旅 (256386.SH)" 或常规简称 "24蚌高01"、"共建02优"
    nm = next(_bond_name_matches(work_s, NEW_BOND_NAME_RE), None)
    bond_name = None
    if nm:
        cand = nm.group(0)
        if (
            not re.fullmatch(r'[0-9a-f]{6,}', cand, re.I)
            and not re.fullmatch(r'\d+(?:Y|D|M|BP|kw|k|w|e|万|亿)', cand, re.I)
            and (not any(w in cand for w in NEW_BOND_NAME_STOPWORDS)
                 or (('中债' in cand or '中证' in cand) and re.fullmatch(BOND_STRUCTURED_NAME_PAT, cand)))
        ):
            # 券名词法也允许括号内的简称修饰，纯数字券码则应与名称拆开。
            bond_name = re.sub(r'\(\d{6,9}\)$', '', cand) if not bond_code else cand
            name_end = nm.start() + len(bond_name)
            spans.append((nm.start(), name_end))
            # 终端逐项列示的券名、无后缀券码、面值。只接纳同一个名下的相邻代码，
            # 不把独立面值、约定号、席位或 QT 号码作为券码交给后续模型猜测。
            if not bond_code:
                tail = line[name_end:]
                token = re.match(
                    r'\s*(?:\(\s*(?P<paren>\d{6,9})\s*\)'
                    r'|[,、:]?\s*(?:债券代码|证券代码|券码|代码)\s*:?\s*(?P<label>\d{6,9})(?![\d.])'
                    r'|[,、]\s*(?P<bare>\d{6,9})\s*[,、]\s*'
                    r'(?=(?:面值|金额|数量|报量)\s*[:：]?\s*\d|\d+(?:\.\d+)?\s*(?:万|亿|千|kw|k|w|e)(?![a-z])))',
                    tail, re.I,
                )
                if token is None and re.search(r'(?:[Tt]|\d)?\s*\+\s*[012](?!\d)', line[:nm.start()]):
                    # 表格换行时数量可能已落在下一分句，上一行以单独的代码列和逗号结束。
                    token = re.fullmatch(r'\s*[,、]\s*(?P<bare>\d{6,9})\s*[,、]\s*', tail)
                if token:
                    group = token.lastgroup
                    bond_code, market = split_code_market(token[group])
                    a, b = token.span(group)
                    spans.append((name_end + a, name_end + b))
    return bond_code, market, bond_name, spans


def _starts_with_own_bot_marker(text: str, profile: dict | None = None) -> bool:
    s = str(text or '').lstrip()
    if not s:
        return False
    prof = _as_profile(profile)
    for pat in prof.get('own_bot_name_patterns') or ():
        if pat and re.match(r'^(?:来自\s*)?' + re.escape(pat), s):
            return True
    if prof.get('enable_test_mask_aliases') and re.match(r'^(?:来自\s*)?中国理财机器人', s):
        return True
    return False


def _ends_with_own_bot_marker(text: str, profile: dict | None = None) -> bool:
    s = str(text or '').rstrip()
    if not s or '来自' not in s:
        return False
    prof = _as_profile(profile)
    for pat in prof.get('own_bot_name_patterns') or ():
        if pat and pat in s and re.search(r'(?:^|\s+)来自\s*' + re.escape(pat) + r'.*$', s):
            return True
    if prof.get('enable_test_mask_aliases') and '中国理财机器人' in s and re.search(r'(?:^|\s+)来自\s*中国理财机器人.*$', s):
        return True
    return False


def _strip_own_bot_marker(line: str, profile: dict | None = None) -> str:
    s = str(line or '')
    prof = _as_profile(profile)
    pats = [p for p in (prof.get('own_bot_name_patterns') or ()) if p]
    if prof.get('enable_test_mask_aliases') and '中国理财机器人' not in pats:
        pats.append('中国理财机器人')
    for pat in pats:
        if pat not in s:
            continue
        ep = re.escape(pat)
        s = re.sub(r'^(?:来自\s*)?' + ep + r'[\s:：,，]*', '', s)
        if '来自' in s:
            s = re.sub(r'\s+来自\s*' + ep + r'.*$', '', s)
    if '来自' in s and '理财机器人' in s:
        s = re.sub(r'\s+来自(?:华夏|中国)?理财机器人.*$', '', s)
    return s.strip()


def _own_identity_name_regex(profile: dict | None = None) -> str:
    prof = _as_profile(profile)
    names: list[str] = []
    for k in ('org_aliases', 'own_product_prefixes', 'own_account_names'):
        for item in prof.get(k) or ():
            tok = str(item or '').strip()
            if tok and tok not in names:
                names.append(tok)
    if prof.get('enable_test_mask_aliases'):
        for tok in ('中国理财', 'XX理财'):
            if tok not in names:
                names.append(tok)
    names.sort(key=len, reverse=True)
    return '|'.join(re.escape(x) for x in names)


def _resolve_effective_message_direction(message: dict, identity_profile: dict | None = None) -> tuple[str, str]:
    """统一判定单条消息的生效方向 ('sent' | 'received') 与发言方角色（DIR-P0-2 / DIR-P0-3）。"""
    prof = _as_profile(identity_profile)
    raw_dir = message.get('message_direction')
    im = message.get('im') if isinstance(message.get('im'), dict) else {}
    sender_id = message.get('sender_id') or im.get('sender_id')
    sender_name = message.get('sender_name') or im.get('sender_name')
    sender_org = message.get('sender_org') or message.get('sender_institution') or im.get('sender_org')
    self_id = message.get('self_id') or im.get('self_id')
    raw_role = message.get('sender_party_role') or message.get('role_raw')
    resolved_dir, party_role = resolve_sender_party(
        sender_id=sender_id,
        sender_name=sender_name,
        sender_org=sender_org,
        self_id=self_id,
        raw_role=raw_role,
        our_party=message.get('our_party'),
        counterparty=message.get('counterparty_name'),
        profile=prof,
    )
    if party_role in ('own_trader', 'own_colleague', 'own_bot') and resolved_dir == 'sent':
        strong_own = bool(
            is_own_bot_uin(sender_id, prof)
            or is_own_bot_name(sender_name, prof)
            or (self_id and sender_id and str(self_id).strip() == str(sender_id).strip())
            or is_own_trader_uin(sender_id, prof)
            or is_own_trader_name(sender_name, prof)
            or (sender_org and classify_institution_tier(sender_org, prof) >= 2)
        )
        if strong_own or raw_dir is None:
            return 'sent', party_role

    raw_text = str(message.get('raw_text') or '')
    if _starts_with_own_bot_marker(raw_text, prof):
        return 'sent', 'own_bot'
    non_empty_lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
    if non_empty_lines and all(_ends_with_own_bot_marker(ln, prof) for ln in non_empty_lines):
        return 'sent', 'own_bot'

    if raw_dir in ('sent', 'received'):
        return raw_dir, (party_role if party_role != 'unknown' else ('own_trader' if raw_dir == 'sent' else 'counterparty'))
    if resolved_dir in ('sent', 'received'):
        return resolved_dir, party_role
    return 'received', 'unknown'


def _inquiry_has_our_involvement(inq: dict | None) -> bool:
    if not isinstance(inq, dict):
        return False
    if inq.get('created_by_our') or inq.get('our_participated'):
        return True
    f = inq.get('fields') or {}
    return any(f.get(k) is not None for k in ('yield_pct', 'volume_wan', 'net_price', 'full_price', 'our_account_raw'))


def _is_group_third_party_cross_match(
    state: dict,
    message: dict,
    inq: dict | None,
    anc: dict | None,
    text: str,
    identity_profile: dict | None = None,
) -> bool:
    """DIR-P0-3：群聊中两段不同外部发言人的 received 消息，若我方从未参与且原文未点名本方机构，禁止撮合为我方成交/对峙。"""
    if message.get('conversation_type') != 'group':
        return False
    if message.get('message_direction') == 'sent':
        return False
    if has_explicit_own_institution_evidence(text, identity_profile):
        return False
    cur_sid = str(message.get('sender_id') or '').strip()
    if inq is not None:
        if _inquiry_has_our_involvement(inq):
            return False
        inq_cp = str(inq.get('counterparty_sender_id') or '').strip()
        if not inq_cp:
            src_rec = (state.get('sources') or {}).get(str(inq.get('created_message_id') or '')) or {}
            inq_cp = str(src_rec.get('sender_id') or '').strip()
        if cur_sid and inq_cp and cur_sid != inq_cp:
            return True
    if inq is None and anc is not None:
        last_q = next((q for q in reversed(state.get('quotes') or []) if q['quote_id'] == anc.get('last_quote_id')), None)
        if last_q is not None and last_q.get('message_direction') == 'received':
            q_sid = str(last_q.get('sender_id') or '').strip()
            if cur_sid and q_sid and cur_sid != q_sid:
                return True
    return False


def _detect_direction(
    line: str,
    direction: str | None,
    *,
    identity_profile: dict | None = None,
) -> tuple[str | None, str | None]:
    """返回 (our_direction, speaker_side)。
    - speaker_side: 说话人自身表达的方向 ('bid' 或 'ofr')
    - our_direction: 折算为本方视角的交易方向 ('bid'=我方买入, 'ofr'=我方卖出)
    """
    s = line.strip()
    is_sent = (direction == 'sent')
    prof = _as_profile(identity_profile)

    # 我方询问对方是否出/有ofr："2.26出吗"、"27有出吗"、"这个有出吗"、"有什么ofr吗"、"你卖吗" -> 我方想买 (our_direction='bid')
    if is_sent and re.search(
        r'(?:(?:有|还(?:能|可以)?|你|你们|您)\s*)?(?:出|卖)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)'
        r'|有(?:什么)?\s*(?:ofr|offer)\s*(?:吗|嘛|么)?',
        s,
        re.I,
    ):
        return 'bid', 'bid'
    # 我方询问对方是否收/买/有bid："2.26收吗?"、"2.26买吗?"、"有bid吗?"、"你收2000吗?" -> 我方想卖 (our_direction='ofr')
    if is_sent and re.search(
        r'(?:(?:有|还(?:能|可以)?|你|你们|您)\s*)?(?:收(?!到|益|盘)|买)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)'
        r'|有(?:什么)?\s*bid\s*(?:吗|嘛|么)',
        s,
        re.I,
    ):
        return 'ofr', 'ofr'
    # 对方询问我方是否收/买："还能多收吗"、"还收吗"、"还要吗"、"2.26收吗" -> 我方为 bid
    if not is_sent and re.search(
        r'还能多收(?:吗|嘛|么)|还收(?:吗|嘛|么)|还要(?:吗|嘛|么)'
        r'|(?:(?:你|你们|您)\s*)?(?:收(?!到|益|盘)|买)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)',
        s,
    ):
        return 'bid', 'ofr'
    # 对方询问我方是否出/卖/有ofr："2.26出吗?"、"还能出吗?"、"有ofr吗?"、"你卖吗?" -> 对方想买，我方为 ofr
    if not is_sent and re.search(
        r'(?:(?:还(?:能|可以)?|有|你|你们|您)\s*)?(?:出|卖)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)'
        r'|有(?:什么)?\s*(?:ofr|offer)\s*(?:吗|嘛|么)',
        s,
        re.I,
    ):
        return 'ofr', 'bid'
    # 经纪商盘口/成交播报："你/你们/您 Bid2.27"、"华夏理财 bid 2.27"、"华夏理财 tkn 中信"、"华夏理财 gvn 中信"
    if not is_sent:
        if re.search(r'(?:你|你们|您)\s*(?:的\s*)?(?<![A-Za-z])bid(?![A-Za-z])', s, re.I):
            return 'bid', 'ofr'
        if re.search(r'(?:你|你们|您)\s*(?:的\s*)?(?<![A-Za-z])(?:ofr|offer)(?![A-Za-z])', s, re.I):
            return 'ofr', 'bid'
        own_pat = _own_identity_name_regex(prof)
        if own_pat:
            s_clean = _strip_external_lookalikes(s, prof)
            if re.search(rf'(?:{own_pat})\s*(?:的\s*)?(?<![A-Za-z])(?:bid|tkn|taken)(?![A-Za-z])', s_clean, re.I):
                return 'bid', 'ofr'
            if re.search(rf'(?:{own_pat})\s*(?:的\s*)?(?<![A-Za-z])(?:ofr|offer|gvn|given)(?![A-Za-z])', s_clean, re.I):
                return 'ofr', 'bid'
            if re.search(rf'(?<![A-Za-z])(?:tkn|taken)(?![A-Za-z])\s*(?:{own_pat})', s_clean, re.I):
                return 'ofr', 'bid'
            if re.search(rf'(?<![A-Za-z])(?:gvn|given)(?![A-Za-z])\s*(?:{own_pat})', s_clean, re.I):
                return 'bid', 'ofr'

    has_bid_kw = bool(
        re.search(
            r'(?<![A-Za-z])(?:bid|tkn|taken)(?![A-Za-z])|(?<![充查回拒代应])收(?!到|益|盘)|买入|(?<![不别没未卖])买(?=\s*\d|$)|押\s*\d|(?:点一下|点点|点了吧|点吧|点了|点~|\d\s*点|(?<![不别没未])(?:可以|能|我|就|直接)\s*点)|来\s*\d|给我|给偶|(?<!不)(?:要\s*\d|要了|也可以要|这个要|我要(?!出|卖))',
            s,
            re.I,
        )
    )
    has_ofr_kw = bool(
        re.search(
            r'(?<![A-Za-z])(?:ofr|offer|gvn|given)(?![A-Za-z])|我也出|挂卖|(?<![退发不没未别卖能])出(?:\s*\d|给|吧|了|$)'
            r'|(?<![退发不没未别卖能报提给])出\s*(?:净价|全价|行权|到期|收益率)\s*[:：]?\s*\d'
            r'|(?<![不没])能出|卖出|(?<![不别没未买挂])卖(?!光|完|空|掉|不了|不出|不掉|不动|方)|给你|(?<!出)给(?=[1-9]\d{2,}|\s*[1-9]\d*\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万))',
            s,
            re.I,
        )
    )

    if has_bid_kw and not has_ofr_kw:
        return ('bid', 'bid') if is_sent else ('ofr', 'bid')
    if has_ofr_kw and not has_bid_kw:
        return ('ofr', 'ofr') if is_sent else ('bid', 'ofr')
    return None, None


def _record_amendment(
    state: dict,
    amendment_list: list[dict],
    *,
    target_type: str,
    entity: dict,
    before_fields: dict,
    after_fields: dict,
    attribution_level: str,
    raw_tokens: dict[str, tuple[str | None, str | None]],
    message_id: str,
) -> None:
    inquiry_keys = (
        'yield_pct',
        'net_price',
        'full_price',
        'volume_wan',
        'our_direction',
        'settlement_raw',
        'our_account_raw',
        'counter_yield_pct',
        'counter_net_price',
        'counter_full_price',
        'counter_volume_wan',
    )
    quote_keys = (
        'bid_yield_pct',
        'ofr_yield_pct',
        'net_price',
        'full_price',
        'bid_volume_wan',
        'ofr_volume_wan',
        'settlement_raw',
    )
    deal_keys = (
        'agreement_no',
        'volume_wan',
        'settlement_raw',
        'clearing_time',
        'counterparty_name',
        'our_account_raw',
        'counterparty_account_raw',
        'account_allocations',
        'unassigned_account_allocations',
        'counterparty_account_allocations',
        'seller_raw',
        'buyer_raw',
        'exercise_flag',
        'exercise_type',
        'is_exercise',
    )
    if target_type == 'quote':
        tracked_keys = quote_keys
    elif target_type == 'deal':
        # 已有成交价不属于可改字段。只记录同笔确认首次补齐的价型，操作为 set。
        tracked_keys = deal_keys + tuple(
            k for k in _OFFER_PRICE_KEYS
            if before_fields.get(k) is None and after_fields.get(k) is not None
        )
        if before_fields.get('settlement_raw') == after_fields.get('settlement_raw'):
            tracked_keys += ('delivery_date',)
        if before_fields.get('volume_parts_wan') or after_fields.get('volume_parts_wan'):
            tracked_keys += ('volume_parts_wan',)
    else:
        tracked_keys = inquiry_keys
    ops = []
    for k in tracked_keys:
        old_v = before_fields.get(k)
        new_v = after_fields.get(k)
        if old_v == new_v or new_v is None:
            continue
        # 仅当此前已有值发生变更，或本轮是针对已存在询价补充/调整关键价量户名时计入修改操作
        if old_v is None and k in ('counter_yield_pct', 'counter_volume_wan', 'our_direction'):
            continue
        delta = None
        unit = ''
        if k.endswith('yield_pct'):
            unit = '%'
            if isinstance(old_v, (int, float)) and isinstance(new_v, (int, float)):
                delta = round((new_v - old_v) * 100.0, 4)  # 以 bp 表示变动
        elif k.endswith('volume_wan'):
            unit = '万元'
            if isinstance(old_v, (int, float)) and isinstance(new_v, (int, float)):
                delta = round(new_v - old_v, 4)
        elif k in ('net_price', 'full_price', 'counter_net_price', 'counter_full_price'):
            unit = '元'
            if isinstance(old_v, (int, float)) and isinstance(new_v, (int, float)):
                delta = round(new_v - old_v, 4)
        raw_tok, notation = raw_tokens.get(k, (None, None))
        ops.append({
            'field': k,
            'operation': 'set' if old_v is None else 'modify',
            'old_value': old_v,
            'new_value': new_v,
            'delta': delta,
            'delta_unit': 'bp' if k.endswith('yield_pct') and delta is not None else (unit if delta is not None else None),
            'unit': unit,
            'raw_token': raw_tok,
            'price_notation': notation,
        })
    if not ops:
        return
    if target_type in ('quote', 'inquiry') and any(
            op['operation'] == 'modify' and op['field'] != 'our_account_raw' for op in ops):
        entity['terms_changed_message_id'] = message_id
    am_id = _alloc_id(state, 'amendment', 'sam')
    amendment = {
        'amendment_id': am_id,
        'target_type': target_type,
        'inquiry_id': entity.get('inquiry_id'),
        'quote_id': entity.get('quote_id') or (entity.get('related_quote_ids') or [None])[-1],
        'bond_code': after_fields.get('bond_code'),
        'bond_name': after_fields.get('bond_name'),
        'base_version': max(1, entity.get('version', 1) - 1),
        'version': entity.get('version', 1),
        'attribution_level': attribution_level,
        'source_message_id': message_id,
        'operations': ops,
        'before_fields': {k: before_fields.get(k) for k in tracked_keys if k in before_fields or k in after_fields},
        'after_fields': {k: after_fields.get(k) for k in tracked_keys if k in before_fields or k in after_fields},
    }
    if target_type == 'deal':
        amendment['deal_id'] = entity.get('deal_id')
        amendment['source_turn'] = state.get('turn_seq')
        for op in ops:
            ev = (entity.get('product_evidence') or {}).get(op['field'])
            if ev and ev.get('source_message_id') == message_id:
                op.update({k: ev[k] for k in ('raw_token', 'match_source', 'product_id', 'score', 'start', 'end') if k in ev})
        entity['last_revision'] = _deal_revision(amendment)
    amendment_list.append(amendment)


def _deal_revision(amendment):
    """确认回单只引用这份修订，不重新发出修改。状态里无需保存整份成交快照。"""
    # 账本同步两个清算字段，业务修订只把同一项变化列一次。两者取值不同时保留全部证据。
    operations = amendment.get('operations') or []
    settlement = next((op for op in operations if op.get('field') == 'settlement_raw'), None)
    return {**{k: amendment.get(k) for k in (
        'deal_id', 'inquiry_id', 'amendment_id', 'base_version', 'version', 'source_message_id', 'source_turn',
    )}, 'status': 'modified', 'operations': [
        {k: op[k] for k in ('field', 'old_value', 'new_value', 'operation', 'raw_token',
                            'match_source', 'product_id', 'score', 'start', 'end') if k in op}
        for op in operations if not (
            settlement and op.get('field') == 'clearing_time'
            and all(op.get(k) == settlement.get(k) for k in ('old_value', 'new_value'))
        )
    ]}


def _confirm_deal_revision(state, deal, mid, evidence=None):
    revision = deal.get('last_revision') or {}
    if evidence is not None and any(op['field'] in ('our_account_raw', 'counterparty_account_raw')
                                    and op['field'] not in evidence for op in revision.get('operations') or []):
        return
    if (revision.get('source_message_id') and revision['source_message_id'] != mid
            and revision.get('version') == deal.get('version')):
        state['sources'][mid].setdefault('confirmed_deals', {})[deal['deal_id']] = {
            k: ev.get('confirmation', ev) for k, ev in (evidence or {}).items()
        }
        _link_message_entity(state, mid, deal['deal_id'])


def _live_deals(state: dict) -> list[dict]:
    return [d for d in (state.get('deals') or []) if d.get('status') not in ('withdrawn', 'cancelled', 'allocated')]


def _deal_by_id(state: dict, deal_id: str | None) -> dict | None:
    if not deal_id:
        return None
    for deal in _live_deals(state):
        if deal.get('deal_id') == deal_id:
            return deal
    return None


def _reply_deals(state: dict, message: dict) -> list[dict]:
    """只能通过被引成交本身或它的确认链定位，父询价不授予修改成交的权限。"""
    ref = _build_reference_context(state, message)
    mid = ref['ref_message_id']
    if ref['diverged']:
        return []
    explicit = message.get('target_quote_id')
    if not mid:
        target = _deal_by_id(state, explicit)
        return [target] if target and _deal_on_message_day(state, target, message) else []
    linked = ref.get('linked_ids') or ()
    matches = [
        d for d in state.get('deals', ())
        if d['deal_id'] in linked or d.get('source_message_id') == mid
        or any(c.get('message_id') == mid for c in _deal_chain(d))
    ]
    # 只允许完整消息引用跨日。被引消息本身必须唯一指向成交，不能靠编号二次猜测。
    if len(matches) > 1 and any(not _deal_on_message_day(state, d, message) for d in matches):
        return []
    # 不能先删除已经撤销的分笔，让原本不唯一的消息引用看起来唯一。
    chosen = [d for d in matches if not explicit or explicit == d['deal_id']]
    return [] if any(d.get('status') in ('withdrawn', 'cancelled', 'allocated') for d in chosen) else chosen


def _reply_targets_deal(state: dict, message: dict) -> dict | None:
    deals = _reply_deals(state, message)
    return deals[0] if len(deals) == 1 else None


_PREVIOUS_TRADE_RE = re.compile(r'上一笔|上一单|上一张|最后一笔')
_PREVIOUS_TERMS = re.compile(
    r'^(?:请|麻烦|帮我|把|将|\s)*(?:' + _PREVIOUS_TRADE_RE.pattern + r')(?:成交单?)?(?:的)?[\s，,:：]*'
)
_TRADE_PRICE_MOVE = re.compile(
    r'(?:上调|下调|调高|调低|抬|涨|跌|降|加|减|提高|降低|往上|往下|上浮|下浮)'
    r'[^，,；;\n]{0,9}(?:价|收益率|%|bp)|(?:价|收益率)[^，,；;\n]{0,5}(?:上调|下调|涨|跌|降|加|减)', re.I,
)


def _deal_on_message_day(state: dict, deal: dict, message: dict) -> bool:
    """跨日复用会话时，按成交来源日判断，不能用后续修改时间把旧成交变为今日成交。"""
    source = (state.get('sources') or {}).get(str(deal.get('source_message_id') or '')) or {}
    day = deal.get('trade_day') or (_business_date(source) if source.get('message_time') else state.get('business_date'))
    return not day or day == _business_date(message)


def _implicit_amend_candidates(state: dict, message: dict, text: str) -> list[dict]:
    if message.get('target_quote_id') or _build_reference_context(state, message)['has_reference']:
        return _reply_deals(state, message)
    live = [d for d in _live_deals(state) if _deal_on_message_day(state, d, message)]
    if live and _PREVIOUS_TRADE_RE.search(text):
        # 先定位再验证有效性。上一笔已撤销、跨日或同条有多笔，不能跳过失效记录改到更早的成交。
        all_deals = state['deals']
        seen = state.get('seen_message_ids') or []
        links = state.get('message_quote_links', {})
        ids = links.get(seen[-2], ()) if len(seen) >= 2 else ()
        linked = [d for d in all_deals if d['deal_id'] in ids]
        if not linked:
            latest = all_deals[-1].get('source_message_id')
            linked = [d for d in all_deals if d.get('source_message_id') == latest]
        eligible = {d['deal_id'] for d in live}
        return linked if all(d['deal_id'] in eligible for d in linked) else []
    return live


def _unique_amend_deal(state: dict, message: dict) -> dict | None:
    """改成交不能在多笔成交里猜。引用优先，其次是已经声明过的那笔，最后才是会话里唯一的一笔。"""
    if _build_reference_context(state, message)['has_reference'] or message.get('target_quote_id'):
        return _reply_targets_deal(state, message)
    pending = _deal_by_id(state, state.get('pending_deal_amend_id'))
    if pending is not None and _deal_on_message_day(state, pending, message):
        return pending
    live = _implicit_amend_candidates(state, message, message.get('raw_text') or '')
    if len(live) == 1 and not any(not _is_focus_closed(state, i) for i in _active_inquiries(state)):
        return live[0]
    return None


def _same_ticket_prices(fields, ticket):
    """同笔完整单至少有一项同型价格可比，所有共同价型必须逐项一致。"""
    common = [k for k in _OFFER_PRICE_KEYS if fields.get(k) is not None and ticket.get(k) is not None]
    return bool(common) and all(_num_close(fields[k], ticket[k], tol=0) for k in common)


def _ticket_identity_matches(fields: dict, ticket: dict) -> bool:
    side = ticket.get('our_direction')
    return (
        _deal_bond_same(fields, ticket)
        and (not side or side == fields.get('our_direction'))
        and (_same_ticket_prices(fields, ticket)
             or (ticket.get('amend_only') and not any(ticket.get(k) is not None for k in _OFFER_PRICE_KEYS)))
    )


def _amendment_name_matches(fields: dict, ticket: dict) -> bool:
    """改成交须同时核对明示的名称和代码，允许同一期次的简称和全称。"""
    a = _norm_deal_bond_name(fields.get('bond_name'))
    b = _norm_deal_bond_name(ticket.get('bond_name'))
    if not a or not b or a == b:
        return True
    if _bond_identity_conflict(a, b):
        return False
    return a in b or b in a


_STANDALONE_CORRECTION_HEADER_RE = re.compile(
    r'^[\s，,:：]*[【\[]?(?:刚才(?:那|这)?(?:几)?笔|这(?:几)?笔|上(?:一|几)?笔)?'
    r'(?:更正|订正|修正|纠正|改一下|改成交|修改成交)[】\]]?[\s，,:：]*$'
)
_AGREEMENT_CLAUSE_RE = re.compile(
    r'[（(【\[]\s*约定(?:编号|号)[ \t]*[:：]?[ \t]*(?:[【\[(（][ \t]*[A-Za-z0-9][A-Za-z0-9_-]*[ \t]*[】\])）]|[A-Za-z0-9][A-Za-z0-9_-]*)\s*[）)】\]]'
    r'|约定(?:编号|号)[ \t]*[:：]?[ \t]*(?:[【\[(（][ \t]*[A-Za-z0-9][A-Za-z0-9_-]*[ \t]*[】\])）]|[A-Za-z0-9][A-Za-z0-9_-]*)',
)
_EXPLICIT_VOL_UNIT_RE = re.compile(r'(?:kw?|ed?|w|千万|亿元?|万元?)\s*$', re.I)


def _is_ticket_block_line(line: str) -> bool:
    """判断前序行是否属于同一连续成交单块（用于将独立「更正：」块头传播给同块内后续多笔成交单）。"""
    s = strip_broker_decor(line).strip()
    if not s or _AMEND_REFUSAL.search(s) or CONDITIONAL_RE.search(s):
        return False
    return bool(
        _TICKET_TRANSFER.search(s)
        or _TICKET_PARTY_LABEL.search(s)
        or _ticket_has_code(s)
        or BOND_NAME_QUOTE_RE.search(s)
        or '机器人' in s
        or '单券汇总' in s
    )


def _ticket_amend_target(state: dict, message: dict, deal_dict: dict, *, separate_legs=False,
                         reserved=()) -> tuple[dict | None, bool]:
    """先定位显式修改或引用。普通回执另按同日约定号、券方向量价核对。"""
    raw = norm_spot_text(str(message.get('raw_text') or ''))
    ev = norm_spot_text(str(deal_dict.get('evidence_text') or ''))
    # 只看本行和紧邻（或连续单据块顶部）的单独改口前缀。拼在下一行的问句、否定或另一段标题不影响当前成交。
    prior = raw.partition(ev)[0].rstrip().splitlines() if ev and ev in raw else []
    rest = ''
    for prev_raw in reversed(prior):
        prev_clean = strip_broker_decor(prev_raw).strip()
        if not prev_clean:
            break
        if _STANDALONE_CORRECTION_HEADER_RE.fullmatch(prev_clean):
            rest = prev_clean
            break
        if not _is_ticket_block_line(prev_raw):
            break
    # 成交单证据可能连带了行首项号、中介标签或括号改口词（「【更正】…」「1) 更正：…」「【国利】1) 【更正】…」）
    ev_clean = strip_broker_decor(ev).lstrip() if ev else ''
    ev_clean = re.sub(r'^(?:[(（]?\d{1,3}[)）\.、]\s*)+', '', ev_clean)
    ev_clean = re.sub(r'^[【\[]\s*(更正|订正|修正|纠正|修改成交|改成交)\s*[】\]]', r'\1 ', ev_clean)
    ev_head = re.split(r'【|(?<!\d)\d\s*[)）]|\d{6,9}', ev_clean, maxsplit=1)[0] if ev_clean else ''
    prefix = rest + ' ' + ev_head
    correction = bool(deal_dict.get('amend_only') or _TICKET_CORRECTION_RE.search(prefix)
                      or _amends_deal_volume(prefix))
    if (_AMEND_REFUSAL.search(prefix) or CONDITIONAL_RE.search(prefix)
            or QUESTION_MARKER_RE.search(ev) or CONDITIONAL_RE.search(ev)):
        return None, True
    reference = _build_reference_context(state, message)
    if reference['has_reference'] or message.get('target_quote_id'):
        candidates = _reply_deals(state, message)
        if not candidates and not correction and not reference['diverged']:
            refs = _lot_reference_ids(message, reference)
            return None, not any(
                _lot_is_referenced(obj, refs) and _deal_bond_same(obj['fields'], deal_dict)
                for obj in [*state['quotes'], *state['inquiries']]
            )
    elif state.get('pending_deal_amend_id'):
        candidates = [d for d in _live_deals(state) if d['deal_id'] == state['pending_deal_amend_id']
                      and _deal_on_message_day(state, d, message)]
    elif correction:
        candidates = _implicit_amend_candidates(state, message, prefix)
    else:
        return None, False
    # 一条引用只约束与它对应的分笔。原单已分配给同文另一张时，独立完整新单仍可自行判断。
    # 明示的更正若争用同一目标，必须报冲突，不能按新成交放行。
    if reserved and candidates:
        candidates = [d for d in candidates if d['deal_id'] not in reserved]
        if not candidates:
            return None, correction
    compatible = [
        d for d in candidates if _ticket_identity_matches(d['fields'], deal_dict)
        and _amendment_name_matches(d['fields'], deal_dict)
        and not _agreement_conflict(d['fields'], deal_dict)
    ]
    if separate_legs and not correction and candidates and not compatible:
        # 旧消息也可能含多笔。剩下的被引行均与本行无关时，不能让它们挡住完整新单。
        return None, False
    if deal_dict.get('agreement_no'):
        numbered = [d for d in compatible if d['fields'].get('agreement_no') == deal_dict['agreement_no']]
        compatible = numbered or compatible
    return (compatible[0], False) if len(compatible) == 1 else (None, True)


def _ticket_product_prefixes(remainder: str, positions: list[int]) -> tuple[dict, str]:
    """按正式单在原消息中的位置，取出它前面的产品改口。后置口语继续走常规入口。"""
    before = {}
    if not positions or not _PRODUCT_CHANGE_RE.search(remainder):
        return before, remainder.strip()
    ticket_idx = 0
    chars = list(remainder)
    for row in re.finditer(r'[^\n]+', remainder):
        line = row[0].strip()
        if not line or not _PRODUCT_LABEL_RE.search(line) or not _PRODUCT_CHANGE_RE.search(line):
            continue
        start = row.end() - len(row[0].lstrip())
        while ticket_idx < len(positions) and positions[ticket_idx] <= start:
            ticket_idx += 1
        if ticket_idx == len(positions):
            break
        before.setdefault(ticket_idx, []).append(line)
        chars[row.start():row.end()] = ' ' * len(row[0])
    return before, ''.join(chars).strip()


def _short_amendment_targets_unique(state: dict, message: dict, tickets: list[dict]) -> bool:
    """同一行更正先核齐全部目标，避免一处券码与名称矛盾时先写另一笔。"""
    seen = set()
    for ticket in tickets:
        target, conflict = _ticket_amend_target(state, message, ticket)
        if conflict or not target or target['deal_id'] in seen:
            return False
        seen.add(target['deal_id'])
    return True


def _ticket_product(raw, profile):
    """分开保留交易主体的全称和产品名。机构后括号中的明确户名优先。"""
    if not raw:
        return None
    text = str(raw).strip()
    if text in (profile.get('own_account_names') or ()):
        return text
    if text in (profile.get('org_aliases') or ()):
        return None
    account = re.search(r'[（(]([^()（）]+)[）)]$', text)
    candidate = account[1].strip() if account else text
    if (re.search(r'\d+\s*号|产品|资管计划|资产管理计划|专户|集合计划', candidate)
            or ACCOUNT_KEYWORDS_RE.fullmatch(candidate)
            or (re.search(r'(?<!\d)\d{1,6}[A-Za-z]?$', candidate) and (
                re.search(r'(?:信托|基金|理财|证券|资管|资产管理)[\u4e00-\u9fffA-Za-z]', candidate)
                or any(p in candidate for p in profile.get('own_managed_series') or ())))
            or any(candidate.startswith(p) for p in profile.get('own_product_prefixes') or ())):
        return candidate
    return None


def _map_ticket_parties(fields, profile):
    """方向可由名称、会话机构或配对询价确定，形成同一份我方、对方账户投影。"""
    side = fields.get('our_direction')
    if side not in ('bid', 'ofr'):
        return
    mine, other = ('buyer_raw', 'seller_raw') if side == 'bid' else ('seller_raw', 'buyer_raw')
    if fields.get(other):
        fields['counterparty_name'] = fields[other]
    for raw_key, account_key in ((mine, 'our_account_raw'), (other, 'counterparty_account_raw')):
        raw = fields.get(raw_key)
        labelled = fields.pop(raw_key.replace('_raw', '_account_raw'), None)
        product = labelled or fields.get(account_key) or _ticket_product(raw, profile)
        if product:
            fields[account_key] = product
            if raw_key == other and raw and not labelled:
                bracket = re.fullmatch(r'(.+?)\s*[（(]([^()（）]+)[）)]', raw)
                if bracket and bracket[2].strip() == product:
                    fields['counterparty_name'] = bracket[1].strip()


def _product_key(name):
    return re.sub(r'(?<=\d)号$', '', _norm_compare_text(name)).upper()


def _ticket_product_position(raw, token, party, start, end, *, own, message_direction=None, identity_profile=None):
    """同一份回执两侧可写同一简称，须在对应买卖方区间内查找。"""
    labels = list(_TICKET_PARTY_LABEL.finditer(raw, start, end))
    if labels:
        for i, label in enumerate(labels):
            if (label[1][0] == '买') == (party == 'buyer_raw'):
                start = label.end()
                if i + 1 < len(labels):
                    end = labels[i + 1].start()
                break
        else:
            return -1
    elif transfer := _TICKET_TRANSFER.search(raw, start, end):
        product_labels = list(_TRANSFER_ACCOUNT_LABEL.finditer(raw, transfer.end(), end))
        left_p, right_p = _ticket_party(transfer[1]), _ticket_party(transfer[3])
        resolved_labels = _resolve_transfer_label_roles(
            product_labels,
            raw,
            end_limit=end,
            right_side='卖' if transfer[2] == '买自' else '买',
            message_direction=message_direction,
            identity_profile=identity_profile,
            parties=(left_p, right_p),
        )
        for label, right, target_side, _ in resolved_labels:
            if not (label['pside'] or ''):
                continue
            if target_side in ('买', '卖'):
                matches = (target_side == '买') == (party == 'buyer_raw')
            else:
                matches = (target_side == '本') == own
            if matches:
                return raw.find(token, label.end(), right)
        if (transfer[2] == '买自') == (party == 'buyer_raw'):
            start, end = transfer.start(1), transfer.start(2)
        else:
            start = transfer.start(3)
    pos = raw.find(token, start, end)
    if pos < 0:
        # 原文可能含全角括号、\r\n 等，在逐字归一文本上查找后映回原文坐标，只接受等长命中。
        text, offs = _norm_char_offsets(raw)
        key = norm_spot_text(token)
        lo = next((i for i, o in enumerate(offs) if o >= start), len(text))
        hi = next((i for i, o in enumerate(offs) if o >= end), len(text))
        hit = text.find(key, lo, hi) if key else -1
        if hit >= 0 and offs[hit + len(key)] - offs[hit] == len(token):
            pos = offs[hit]
    return pos


def _norm_char_offsets(raw):
    """按字符簇（基字符+Unicode 组合音标，或 \r\n）执行 norm_spot_text，返回归一文本及各字符原文下标。"""
    chars, offs, i, n = [], [], 0, len(raw)
    while i < n:
        if raw[i] == '\r':
            chars.append('\n')
            offs.append(i)
            i += 2 if i + 1 < n and raw[i + 1] == '\n' else 1
            continue
        j = i + 1
        while j < n and unicodedata.combining(raw[j]):
            j += 1
        piece = norm_spot_text(raw[i:j])
        chars.append(piece)
        offs.extend([i] * len(piece))
        i = j
    return ''.join(chars), offs + [n]


def _norm_raw_offsets(raw, norm_raw):
    """norm_raw（归一、去占位符、去首尾空白）到原文的坐标表。无法逐簇对齐时返回 None。"""
    text, offs = _norm_char_offsets(raw)
    if text != norm_spot_text(raw):
        return None
    out, mapped, last = [], [], 0
    for m in PLACEHOLDER_NOISE_RE.finditer(text):
        out += [text[last:m.start()], ' ']
        mapped += offs[last:m.start()] + [offs[m.start()]]
        last = m.end()
    out.append(text[last:])
    mapped += offs[last:-1]
    text = ''.join(out)
    lead = len(text) - len(text.lstrip())
    if text.strip() != norm_raw:
        return None
    return mapped[lead:lead + len(norm_raw)] + [len(raw)]


def _map_ticket_offsets(raw_text, norm_raw, positions):
    """将 norm_raw 中的单据起始坐标映回 raw_text；无法逐簇对齐时按单据首行片段顺序定位，避免错位切片。"""
    if not positions or raw_text == norm_raw:
        return list(positions)
    offsets = _norm_raw_offsets(raw_text, norm_raw)
    if offsets is not None:
        return [offsets[min(p, len(offsets) - 1)] for p in positions]
    mapped, cursor = [], 0
    for p in positions:
        seg = norm_raw[p:].splitlines()[0].strip() if p < len(norm_raw) else ''
        hit = -1
        for probe in (seg[:24], seg[:12], seg[:6]):
            if probe:
                hit = raw_text.find(probe, cursor)
                if hit >= 0:
                    break
        if hit < 0:
            hit = cursor
        mapped.append(hit)
        cursor = hit
    return mapped


def _deal_products(message, fields, deal, issues, *, start=0, end=None):
    """只在本条原文、本张单据、本方或对手已确定的户名跨度上查候选。"""
    raw = str(message.get('raw_text') or '')
    original = (deal or {}).get('fields') or {}
    profile = extract_identity_profile(message)
    msg_dir = message.get('message_direction')
    proof = {}
    for field in ('our_account_raw', 'counterparty_account_raw'):
        token = fields.get(field)
        if not token:
            continue
        own = field == 'our_account_raw'
        direction = fields.get('our_direction') or original.get('our_direction')
        party = 'buyer_raw' if (direction == 'bid') == own else 'seller_raw'
        pos = _ticket_product_position(
            raw, token, party, start, len(raw) if end is None else end,
            own=own, message_direction=msg_dir, identity_profile=profile,
        )
        ev = {'source_message_id': str(message['message_id']), 'raw_token': token, 'match_source': 'raw'}
        span = original_business_span(message, pos, pos + len(token)) if pos >= 0 else None
        if span:
            ev.update(start=span[0], end=span[1], raw_token=raw[pos:pos + len(token)])
            resolver = message.get('_product_resolver')
            if own and callable(resolver):
                ev.update(resolver(ev, field))
        if not own:
            # 对手户不进入产品主数据，不复用旧版本曾绑定的标准名或主键。
            proof[field] = ev
            continue
        old = original.get(field)
        prior = ((deal or {}).get('product_evidence') or {}).get(field) or {}
        value = ev.get('standard_name') or token
        same_id = ev.get('product_id') and prior.get('product_id') == ev['product_id']
        same_name = _product_key(old) in (_product_key(value), _product_key(token)) or (
            prior.get('raw_token') and _product_key(prior['raw_token']) == _product_key(token))
        conflict = same_name and prior.get('product_id') and ev.get('product_id') and not same_id
        if conflict or ev['match_source'] == 'review':
            issues.append({'code': 'DEAL_PRODUCT_AMBIGUOUS', 'source': 'deal_terms', 'message_id': message['message_id'],
                           'target_ref': (deal or {}).get('deal_id'), 'field': field, 'suggestion': token,
                           'reason': '同名产品主键不一致，保留原值待核' if conflict else '产品候选同分或归属冲突，保留原值待核'})
            if old:
                fields.pop(field, None)
                fields.pop(party, None)
                continue
        elif old and (same_id or (same_name and not ev.get('product_id'))):
            value = old
            if original.get(party) and fields.get(party):
                fields[party] = original[party]
            if prior:
                ev = {**prior, 'confirmation': ev}
        fields[field] = value
        proof[field] = ev
    return proof


_PRODUCT_LABEL_RE = re.compile(
    r'(?:(?P<side>本方|我方|你方|贵方|对方|对手方?|交易对手|买入方|卖出方|买方|卖方)(?:的)?\s*)?'
    r'(?P<field>产品(?:名称|名字|名|户名|户)?|户名|账户(?:名称|名)?|账号|帐户(?:名)?|户)'
    r'|(?P<party>买入方|卖出方|买方|卖方)'
)
_PRODUCT_AMEND_NON_ASSERTIVE = re.compile(
    r'询价|报价|挂单|条件|要是|假如|假设|若|如果|的话|可能|暂时|考虑|计划改|先别|不改|别改|'
    r'行不行|是否|能否|可否|可以吗|可以么|确认下|[?？]|待定|待确认|待补|待通知|待发|'
    r'未定|未确定|没定|没确定|稍后|稍等|晚点|回头|等下|等会|等确认|再确认|再发|再补|'
    r'哪个|哪一|哪只|什么|怎么|多少|请问|麻烦给|请提供|给一下|发一下|拟用|暂用|'
    r'待审批|待落实|待提供|待核|待回复|拟定|确定后|确认后|核实后|谁|能用|可以用'
)
_NAMED_TRADE_PARTY = re.compile(
    # 只用于 fullmatch。期次只核末位数字，前面的数字由 .{2,} 吸收，避免长数字串回溯。
    r'.{2,}(?:银行|证券|信托|基金|理财|保险|资产管理|资管|财务公司)(?:股份有限公司|有限责任公司|有限公司)?'
    r'|.{2,}(?:[一二三四五六七八九十百\d](?:号|期|类)|(?:集合|资管|信托|资产管理)计划)'
)


def _amend_product_name(value, profile):
    """户名后的份额或类别括注属于产品，不能按机构下的账户截取。"""
    if value and re.search(r'\d+号\s*[（(][^()（）]+[）)]$', value):
        return _standalone_product(value)
    return _ticket_product(value, profile)


def _account_mention(value, evidence):
    """只使用与当前户名一致的原文证据，避免旧版本简称复活。"""
    if value and evidence:
        token = evidence.get('raw_token')
        if token and _product_key(evidence.get('standard_name') or token) == _product_key(value):
            return token
    return value


def _amend_product_for_side(value, role, deal, message, profile):
    """先校验机构与成交侧，再核对实际户名。改户与回答问户共用同一归属判断。"""
    fields = deal['fields']
    mine = role == 'our_account_raw'
    text = norm_spot_text(value).strip()
    aliases = tuple(profile.get('org_aliases') or ()) + (message.get('our_institution'),)
    peers = (_ticket_institution(fields), _dialog_institution(message))
    wrapped = re.fullmatch(r'([^()]+?)\s*(?:\(([^()]*(?:\([^()]+\)[^()]*)?)\)|[-—]\s*(.+))', text)
    if wrapped and not _ticket_product(wrapped[1].strip(), profile):
        outer = wrapped[1].strip()
        inner = (wrapped[2] or wrapped[3] or '').strip()
        local = any(outer == alias or (len(alias) > 2 and _ticket_party_matches(outer, alias))
                    for alias in aliases if alias)
        peer = any(_ticket_party_matches(outer, name) for name in peers if name)
        if local or peer:
            if local == peer or local != mine or not _amend_product_name(inner, profile):
                return None
            value = inner
        elif (wrapped[2] and _TICKET_INST_EXTRACT_RE.fullmatch(outer)
              and not (mine and classify_institution_tier(value, profile) > 0)):
            # 未知机构不能替换交易主体。已配置的受托、通道产品原名仍可使用。
            return None
    # 无分隔符时仅用“完整机构 + 原户名”核实旧户，不从信托产品等自由文本里猜机构边界。
    key = _product_key(value)

    def matches_account(field, institutions):
        old = fields.get(field)
        if not old:
            return False
        mention = _account_mention(old, (deal.get('product_evidence') or {}).get(field))
        names = {_product_key(old), _product_key(mention)}
        return key in names or any(key == _product_key(inst) + name
                                   for inst in institutions if inst for name in names if name)

    own_product = matches_account('our_account_raw', aliases)
    peer_product = matches_account('counterparty_account_raw', peers)
    if mine and peer_product and not own_product:
        return None
    if not mine and not peer_product and (own_product or classify_institution_tier(value, profile) >= 1):
        return None
    return value


def _deal_product_dialogue(state, message, text, reference, pending, issues):
    """问户只绑定当日唯一成交。下一轮须由所问一侧明确作答，显式引用优先。"""
    if not state.get('deals') or message.get('conversation_type') == 'group' or not text or len(text) > 260:
        return None
    text = strip_broker_decor(text).strip(' \t,。!~')
    mid = str(message['message_id'])
    sent = message.get('message_direction') == 'sent'
    quoted = reference['has_reference'] or message.get('target_quote_id')
    label = _PRODUCT_LABEL_RE.search(text)
    asking = (label and label['field'] and not _PRODUCT_CHANGE_RE.search(text)
              and re.search(r'哪[只个一款家笔边]|什么|[?？]|请问|(?:发|给|提供|报|补|告诉)(?:我|下|一下|个)'
                            r'|(?:请|麻烦|烦请)(?:发|给|提供|告知|告诉)', text))
    if not asking and not pending:
        return None
    if re.search(r'询价|报价|出给|卖给|买自|分配|分别|各放|\b(?:bid|ofr|offer)\b', text, re.I):
        return None
    agreements = _TICKET_AGREEMENT.findall(text)
    matches = _implicit_amend_candidates(state, message, text)
    if agreements:
        matches = [d for d in matches if len(agreements) == 1 and d['fields'].get('agreement_no') == agreements[0].upper()]
        text = _AGREEMENT_CLAUSE_RE.sub('', text).strip(' \t,;:')
    if asking:
        if (CONDITIONAL_RE.search(text) or re.search(r'不要|不必|不用|不是|暂缓|别发|取消|否认|改价|改量', text)):
            return False
        codes = re.findall(r'(?<![A-Za-z\d])(\d{6,9})(?:\.(IB|SH|SZ|BJ))?(?![A-Za-z\d])', text, re.I)
        if codes:
            matches = [d for d in matches if len(codes) == 1 and d['fields'].get('bond_code') == codes[0][0]
                       and (not codes[0][1] or d['fields'].get('market') == codes[0][1].upper())]
        names = {m[0] for m in _bond_name_matches(text)}
        if names:
            matches = [d for d in matches if names == {d['fields'].get('bond_name')}]
        if len(matches) != 1:
            issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
            return False
        target = matches[0]
        party = re.search(r'(买入?方|卖出?方|本方|我方|你方|贵方|对方|对手方?)', text)
        own = spot_product_owner(party[0], message.get('message_direction'),
                                 target['fields'].get('our_direction')) if party else not sent
        if own is None:
            return False
        field = 'our_account_raw' if own else 'counterparty_account_raw'
        state['pending_deal_product_question'] = {
            'deal_id': target['deal_id'], 'field': field, 'source_message_id': mid, 'trade_day': _business_date(message),
        }
        _link_message_entity(state, mid, target['deal_id'])
        return False

    parts = [part.strip() for part in re.split(r'[,;\n]', text) if part.strip()]
    if not parts or _AMEND_REFUSAL.search(text) or CONDITIONAL_RE.search(text) or _PRODUCT_CHANGE_RE.search(parts[0]):
        return None
    if _PRODUCT_AMEND_NON_ASSERTIVE.search(text) or re.search(
            r'净价|全价|收益率|成交|行权|到期|改量|撤回|我看看|我问问|我确认|或者|还是|备选|打算|拟用', text):
        return None
    body = re.sub(r'^(?:我方|本方|我们的?|收款|付款)?(?:产品(?:名称|名|户)?|户名|账户)?\s*(?:是|为|用|走|放在?|[:：])?\s*', '', parts[0])
    name = _ticket_party(body)
    profile = extract_identity_profile(message, state)
    product = _standalone_product(name) or (name if _ticket_product(name, profile) else None)
    if (not product or not re.fullmatch(r'[\u4e00-\u9fffA-Za-z0-9()（）·_.\- ]{2,100}', product)
            or len(re.findall(r'\d+\s*号', product)) > 1 or re.search(r'买入|卖出|清算|约定|[0-9](?:万|亿)', product)):
        return None
    clearing = None
    for part in parts[1:]:
        settle = _SETTLE_AMEND_RE.fullmatch(part)
        if settle:
            value = settle[1] or settle[2]
            if clearing or not resolve_delivery_date(value, message.get('message_time')):
                return False
            clearing = value
        elif not re.fullmatch(r'(?:询价留痕人?|留痕人?|联系人|交易员|经办人|QT号?|电话).+|[\u4e00-\u9fff]{2,4}', part, re.I):
            return None
    field = 'our_account_raw' if sent else 'counterparty_account_raw'
    if pending and (not quoted or reference.get('ref_message_id') == pending['source_message_id']):
        matches = [d for d in matches if d['deal_id'] == pending['deal_id']]
        if (pending['trade_day'] != _business_date(message) or field != pending['field']
                or (state['sources'].get(pending['source_message_id']) or {}).get('message_direction') == message.get('message_direction')):
            return False
    if len(matches) != 1:
        return False if pending else None
    target = matches[0]
    allocation = 'account_allocations' if sent else 'counterparty_account_allocations'
    product = _amend_product_for_side(product, field, target, message, profile)
    if not product or len(target['fields'].get(allocation) or []) > 1:
        issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
        return False
    changes = {field: product}
    if clearing:
        changes['settlement_raw'] = clearing
    return target, changes


def _deal_product_instruction(state, message, line):
    """返回 (目标成交、产品归属、新值)。无产品修改指令则不干预询价及普通分配。"""
    if not state.get('deals') or not line or len(line) > 260:
        return None
    text = strip_broker_decor(norm_spot_text(line)).strip(' \t，,。!！~～')
    text = re.sub(r'^(?:更正|修改|修正)[，,：:\s]+(?=.*(?:改|换|更正))', '', text)
    text = re.sub(r'[\s,，]*(?:谢谢|辛苦了?|麻烦了|多谢|劳驾)(?:啦|哈|啊)?$', '', text)
    if re.match(rf'^(?:把)?(?:改|更正|修改|更改)?{_CP_LABEL}(?!方|的?\s*(?:产品|账户|户名))', text):
        return None
    change = _PRODUCT_CHANGE_RE.search(text)
    if change and re.fullmatch(r'(?:这笔|那笔|该笔|这张单)?(?:本方|对方|我方|你方|贵方)', text[:change.start()].strip()):
        # 省略“产品”时仍要有新户名依据。用原名的原文跨度交给 ES，不修改消息。
        if _amend_product_name(text[change.end():].strip(), extract_identity_profile(message,state)):
            text = text[:change.start()] + '产品' + text[change.start():]
            change = _PRODUCT_CHANGE_RE.search(text)
    label = _PRODUCT_LABEL_RE.search(text)
    ref = _build_reference_context(state, message)
    quoted = bool(ref['has_reference'] or message.get('target_quote_id'))
    pending = _deal_by_id(state, state.get('pending_deal_amend_id'))
    if not (change or quoted or pending):
        return None
    profile = extract_identity_profile(message, state)
    if change:
        left, value = text[:change.start()].rstrip(), text[change.end():].lstrip(' ，,：:')
        if label and label.start() >= change.end():
            # 指令在最前面时，券码或“上一笔”仍然是定位条件。若已写“改为”，右边整体是新值。
            if change[0][-1] not in '为成到至':
                left += text[change.end():label.start()]
                value = text[label.end():]
            else:
                label = _PRODUCT_LABEL_RE.search(left)
    else:
        if not label and not _amend_product_name(text, profile):
            return None
        left, value = (text[:label.start()], text[label.end():]) if label else ('', text)
    if label and label[0] in left:
        if left.endswith(label[0]) or not left[:label.start()] or re.match(r'^(?:由|从)', left[label.end():]):
            left = left[:label.start()] + left[label.end():]
        else:
            label = None
    asserted = bool(change or re.match(r'^\s*(?:[：:]|是|为|用)', value))
    left = re.sub(r'^(?:老板|麻烦|请|帮我|把|将|刚刚|刚才|这笔|那笔|成交单?|的|由|从|[,，:：\s])+', '', left)
    left = re.sub(r'(?:这笔|那笔|成交单?|的|[,，:：\s])+$', '', left)
    value = re.sub(r'^(?:一下|下|为|成|至|到|是|用|改为|改成|[,，:：\s])+', '', value).strip(' ，,。!！')
    if value.startswith('【') and value.endswith('】'):
        value = value[1:-1].strip()
    side = (label['side'] or label['party']) if label else None
    candidates = _reply_deals(state, message) if quoted else (
        [pending] if pending else _implicit_amend_candidates(state, message, left)
    )
    if not _amend_product_name(value, profile):
        if not label:
            return None
        # 引用只定位成交。“产品是/产品名：”仅是标签；新值须能识别为实际户名、产品或明确交易主体。
        named_party = value in (profile.get('org_aliases') or ()) or _NAMED_TRADE_PARTY.fullmatch(value)
        if not (asserted and (not value or named_party)):
            return None, None, None
    if not change and value and not label and not candidates:
        return None
    if not quoted and not pending and not left and any(
            not _is_focus_closed(state, i) for i in _active_inquiries(state)) and '成交' not in text:
        return None
    if left and not _PREVIOUS_TRADE_RE.fullmatch(left):
        ordinal = re.fullmatch(r'第([一二三四五六七八九]|\d{1,2})(?:笔|条|单|只)', left)
        if ordinal and candidates:
            pos = int(ordinal[1]) if ordinal[1].isdigit() else '一二三四五六七八九'.index(ordinal[1]) + 1
            if not quoted:
                candidates = [d for d in candidates if d.get('source_message_id') == candidates[-1].get('source_message_id')]
            candidates = candidates[pos - 1:pos] if pos > 0 else []
        else:
            matched = []
            for d in candidates:
                f = d['fields']
                if left in (f.get('our_account_raw'), f.get('counterparty_account_raw'), f.get('buyer_raw'), f.get('seller_raw')):
                    matched.append(d)
                elif left in (f.get('bond_code'), f.get('bond_name'), d.get('deal_id')) or (
                        f.get('bond_code') and left.upper() == str(f['bond_code']) + '.' + str(f.get('market') or '')):
                    matched.append(d)
            candidates = matched
    if not label and not left and not (quoted or pending or '成交' in text):
        # “改某机构”保留原有对手修改语义，只有已写明产品的单据才支持省略字段名。
        candidates = [d for d in candidates if (d.get('fields') or {}).get('our_account_raw')]
        if not candidates:
            return None
    if len(candidates) != 1 or _AMEND_REFUSAL.search(text) or _PRODUCT_AMEND_NON_ASSERTIVE.search(text):
        return None, None, None
    deal = candidates[0]
    f = deal['fields']
    if not side and left and left in (f.get('counterparty_name'), f.get('counterparty_account_raw')):
        side = '对手'
    mine = spot_product_owner(side, message.get('message_direction'), f.get('our_direction')) if side else True
    if mine is None:
        return None, None, None
    role = 'our_account_raw' if mine else 'counterparty_account_raw'
    if pending and not side and not quoted:
        role = state.get('pending_deal_product_role') or role
    if value:
        value = _amend_product_for_side(value, role, deal, message, profile)
        if not value:
            return None, None, None
    if ((role == 'our_account_raw' and len(f.get('account_allocations') or []) > 1)
            or (role == 'counterparty_account_raw' and len(f.get('counterparty_account_allocations') or []) > 1)):
        return None, None, None
    if not value and change and label:
        return deal, role, None
    if (not re.fullmatch(r'[\u4e00-\u9fffA-Za-z0-9()（）·_\-]{2,100}', value)
            or not re.search(r'[\u4e00-\u9fffA-Za-z]', value)
            or re.search(r'清算|报价|交割|收益率|净价|全价|行权|到期|成交|改量|金额|面值|数量|买入|卖出|\d+(?:亿元?|万元?|kw|k)$', value, re.I)
            or _PRODUCT_CHANGE_RE.search(value) or value.lower() in _CP_RENAME_REJECT):
        return None, None, None
    return deal, role, value


def _product_change_terms(state, message, text):
    """同一句改产品和量、清算、行权或明确引用时的价格时，先校验同一目标，再一次写入。"""
    extra = {}
    has_ref_deal = _has_explicit_live_deal_ref(state, message) is not None
    if _PRODUCT_LABEL_RE.search(text) and _PRODUCT_CHANGE_RE.search(text):
        keep = []
        for part in re.split(r'(?<!\d)[,，]|[,，](?!\d)|[;；]', text):
            part = part.strip()
            if not part:
                continue
            amount = re.fullmatch(
                r'(?:(?:成交)?(?:数)?(?:量|面额|面值|金额)\s*(?:改|修改|更改|更正|调整|变更)|(?:改|修改|更改|更正|调整|变更)(?:成交)?(?:数)?(?:量|面额|面值|金额))(?:为|成|到|至)?\s*(.+)',
                part,
            )
            settlement = _SETTLE_AMEND_RE.fullmatch(part)
            exercise = re.fullmatch(r'(?:行权|到期)?(?:改|修改|更改|更正|调整)(?:为|成)?(行权|到期)', part)
            price_edit = _parse_explicit_price_amend(part)
            if amount and _amends_deal_volume(part):
                key = 'volume_wan'
                val, parts = parse_amount_expression(amount[1], domain='spot')
                if val and len(parts) > 1:
                    extra['volume_parts_wan'] = parts
            elif settlement:
                key, val = 'settlement_raw', settlement[1] or settlement[2]
                if not resolve_delivery_date(val, message.get('message_time')):
                    val = None
            elif exercise:
                key, val = 'exercise_flag', exercise[1]
            elif price_edit is not None:
                if not has_ref_deal:
                    return None, None, None, {}
                key, val = price_edit
                extra['_allow_price_amend'] = True
            elif _LOCKED_DEAL_FIELD_AMEND_RE.search(part) and not _PRODUCT_LABEL_RE.search(part):
                # 含锁定项（方向/债券/无引用改价）的混合改单整体原子拒绝，绝不部分落账
                return None, None, None, {}
            else:
                keep.append(part)
                continue
            if not val or key in extra:
                return None, None, None, {}
            extra[key] = val
        if len(keep) > 1 and all(_PRODUCT_LABEL_RE.search(s) and _PRODUCT_CHANGE_RE.search(s) for s in keep):
            # 双方户名分别校验角色与目标，不能把两张单的修改串到同一编号。
            parsed = [_deal_product_instruction(state, message, s) for s in keep]
            if (len(parsed) != 2 or not all(x and x[0] and x[2] for x in parsed)
                    or parsed[0][0] is not parsed[1][0] or parsed[0][1] == parsed[1][1]):
                return None, None, None, {}
            extra[parsed[1][1]] = parsed[1][2]
            keep = keep[:1]
        if extra:
            text = ','.join(keep)
    action = _deal_product_instruction(state, message, text)
    if not action:
        return None
    deal, role, value = action
    if extra and (not deal or not value or (
        'volume_wan' in extra and not _valid_trade_size(extra['volume_wan'])
    )):
        return None, None, None, {}
    return deal, role, value, extra


def _consume_strict_deal_amend_utterance(
    state: dict,
    message: dict,
    line: str,
    *,
    amendment_results: list[dict],
    deal_results: list[dict] | None,
    current_items: list[dict],
    intents: list[str],
    attribution_records: list[tuple[str, str]],
    seg_rec,
    issues: list[dict],
    gate_reasons: list[str],
    original_line: str = '',
) -> bool:
    """处理明确的改量、改清算、改户。约定号用于限定成交，不作为价格或数量。"""
    text = (line or '').strip()
    if _AMEND_REFUSAL.search(text) or CONDITIONAL_RE.search(text):
        return False
    agreement = list(_TICKET_AGREEMENT.finditer(text))
    previous = _PREVIOUS_TERMS.match(text)
    changes_terms = previous and not _PRODUCT_LABEL_RE.search(text) and (
        (_PRODUCT_CHANGE_RE.search(text) and re.search(
            r'量|面值|金额|清算|交割|价格|价|收益率|方向|债券|券码|买入|卖出|bid|ofr|offer|\d', text, re.I))
        or _TRADE_PRICE_MOVE.search(text[previous.end():])
    )
    if (agreement and (_PRODUCT_CHANGE_RE.search(text) or _PRODUCT_LABEL_RE.search(text))) or changes_terms:
        # 逗号后的「可以吗」「如果同意」仍约束前面的改量。只核验原行，独立的下一行单据照常判断。
        evidence = original_line or text
        if (_PRODUCT_AMEND_NON_ASSERTIVE.search(evidence) or QUESTION_MARKER_RE.search(evidence)
                or CONDITIONAL_RE.search(evidence) or _AMEND_REFUSAL.search(evidence)):
            gate_reasons.append('HOLD_CHAT')
            return True
        matches = _implicit_amend_candidates(state, message, text)
        if agreement:
            matches = [d for d in matches if d['fields'].get('agreement_no') == agreement[0][1].upper()]
        if len(agreement) > 1 or len(matches) != 1:
            issues.append({'message_id': message['message_id'], 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
            gate_reasons.append('DEAL_LOCKED')
            return True
        target = matches[0]
        message = dict(message, target_quote_id=target['deal_id'])
        text = _AGREEMENT_CLAUSE_RE.sub('', text).strip(' \t,，:：;；。')
        if not _PRODUCT_LABEL_RE.search(text):
            if previous:
                text = _PREVIOUS_TERMS.sub('', text, count=1)
                if _NON_DEAL_CHANGE.search(text):
                    gate_reasons.append('HOLD_CHAT')
                    return True
            amount = re.fullmatch(
                r'(?:把|将)?(?:这笔|该笔|本笔)?(?:的)?\s*(?:(?:成交)?(?:数)?(?:量|面值|金额)\s*(?:改|更正|调整|变更|修改|更改)|改(?:成交)?(?:数)?(?:量|面值|金额))'
                r'(?:一下|下)?(?:为|成|到|至)?\s*(.+)', text,
            )
            bare_amount = None if amount else re.fullmatch(
                r'(?:把|将)?(?:这笔|该笔|本笔)?\s*(?:改|更正|调整|变更|修改|更改)(?:一下|下)?(?:为|成|到|至)\s*(.+)', text,
            )
            settle = _SETTLE_AMEND_RE.fullmatch(text)
            if amount:
                quantity = parse_single_volume(amount[1])
            elif bare_amount and _EXPLICIT_VOL_UNIT_RE.search(bare_amount[1]):
                quantity = parse_single_volume(bare_amount[1])
            else:
                quantity = None
            clearing = (settle[1] or settle[2]) if settle else None
            if not ((quantity and _valid_trade_size(quantity))
                    or (clearing and resolve_delivery_date(clearing, message.get('message_time')))):
                issues.append({'message_id': message['message_id'], 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
                gate_reasons.append('DEAL_LOCKED')
                return True
            if _apply_deal_amendment(
                state, target, message, amendment_results, volume_wan=quantity, settlement_raw=clearing,
                attribution_level='L2_REPLY_REFERENCE',
            ):
                if deal_results is not None:
                    deal_results.append(copy.deepcopy(target))
                current_items.append(copy.deepcopy(target))
                if 'DEAL_AMEND' not in intents:
                    intents.append('DEAL_AMEND')
                attribution_records.append(('L2_REPLY_REFERENCE', '按指定约定号修改成交' if agreement else '按明确指向的上一笔成交修改'))
            return True
    if (state.get('deals') and _PRODUCT_LABEL_RE.search(text)
            and _PRODUCT_AMEND_NON_ASSERTIVE.search(text)
            and (message.get('reply_to_message_id') or message.get('target_quote_id') or _PRODUCT_CHANGE_RE.search(text))):
        gate_reasons.append('HOLD_CHAT')
        if seg_rec is not None:
            seg_rec.speech_act = 'HOLD_CHAT'
        return True
    # 买方/卖方后面的「机构」不能被当成产品户。改机构即使同时有活动询价也必须留痕。
    rename_text = text.strip(' ，,。!！')
    if not _CP_RENAME_RE.fullmatch(rename_text):
        rename_text = _AMEND_TRADE_PREFIX.sub('', rename_text)
    role_change = re.match(r'^(?:把)?(?:改|更改|更正)?(买入?|卖出?)方机构', rename_text)
    renamed = _CP_RENAME_RE.match(rename_text)
    action = None if renamed and role_change else _product_change_terms(state, message, text)
    if action:
        target, role, value, changes = action
        if target is None:
            gate_reasons.append('DEAL_LOCKED')
            issues.append({'message_id': message['message_id'], 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
            attribution_records.append(('UNRESOLVED', '成交产品修改须明确唯一成交、账户归属和新产品名'))
            return True
        if value is None:
            state['pending_deal_amend_id'] = target['deal_id']
            state['pending_deal_product_role'] = role
        else:
            changes[role] = value
            product_fields = {k for k in ('our_account_raw','counterparty_account_raw') if k in changes}
            evidence = _deal_products(message, changes, target, issues)
            if not product_fields.issubset(changes):
                gate_reasons.append('DEAL_LOCKED')
                return True
            allow_price = bool(changes.pop('_allow_price_amend', False))
            if _apply_deal_amendment(
                state, target, message, amendment_results,
                attribution_level='L2_REPLY_REFERENCE', product_evidence=evidence,
                allow_price_amend=allow_price, **changes,
            ):
                if deal_results is not None:
                    deal_results.append(copy.deepcopy(target))
                current_items.append(copy.deepcopy(target))
        if 'DEAL_AMEND' not in intents:
            intents.append('DEAL_AMEND')
        attribution_records.append(('L2_REPLY_REFERENCE', f"明确指定成交 {target['deal_id']} 的产品修改"))
        if seg_rec is not None:
            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            seg_rec.target_refs.append(target['deal_id'])
            if value:
                seg_rec.written_fields.extend(changes)
        return True
    if _DEAL_AMEND_ARM_RE.search(text) and not _amends_deal_volume(text):
        target = _unique_amend_deal(state, message)
        if target is None:
            return False
        state['pending_deal_amend_id'] = target.get('deal_id')
        state.pop('pending_deal_product_role', None)
        if 'DEAL_AMEND' not in intents:
            intents.append('DEAL_AMEND')
        attribution_records.append(('L2_REPLY_REFERENCE', f"声明修改成交 {target.get('deal_id')}，尚未改债券、价格和方向"))
        if seg_rec is not None:
            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            seg_rec.target_refs.append(target.get('deal_id'))
        return True
    if not renamed:
        settle_m = _SETTLE_AMEND_RE.fullmatch(text)
        if not settle_m:
            # 明确引用单笔活跃成交单时，允许显式改成交价（如「价格改为2.30」「净价改为100.15」），债券与方向仍锁定；
            # 无引用或含方向/债券等锁定项的混合改单整条原子拒绝（DEAL_LOCKED）。
            ref_deal = _has_explicit_live_deal_ref(state, message)
            parts_multi = [p.strip() for p in re.split(r'(?<!\d)[,，]|[,，](?!\d)|[;；]', text) if p.strip()]
            if len(parts_multi) >= 2 and any(_LOCKED_DEAL_FIELD_AMEND_RE.search(p) for p in parts_multi):
                locked_target = ref_deal or _unique_amend_deal(state, message)
                if locked_target is not None:
                    evidence = original_line or text
                    if (_PRODUCT_AMEND_NON_ASSERTIVE.search(evidence) or QUESTION_MARKER_RE.search(evidence)
                            or CONDITIONAL_RE.search(evidence) or _AMEND_REFUSAL.search(evidence)):
                        gate_reasons.append('HOLD_CHAT')
                        return True
                    # 仅当明确引用单笔成交且每一段均为合法可改字段（量/清算/行权/价格）时才原子落账
                    parsed_multi: dict = {}
                    allow_multi_price = False
                    ok_multi = ref_deal is not None
                    if ok_multi:
                        for p in parts_multi:
                            pm_amt = re.fullmatch(
                                r'(?:(?:成交)?(?:数)?(?:量|面额|面值|金额)\s*(?:改|修改|更改|更正|调整|变更)|(?:改|修改|更改|更正|调整|变更)(?:成交)?(?:数)?(?:量|面额|面值|金额))(?:为|成|到|至)?\s*(.+)',
                                p,
                            )
                            pm_set = _SETTLE_AMEND_RE.fullmatch(p)
                            pm_ex = re.fullmatch(r'(?:行权|到期)?(?:改|修改|更改|更正|调整)(?:为|成)?(行权|到期)', p)
                            pm_px = _parse_explicit_price_amend(p)
                            if pm_amt and _amends_deal_volume(p):
                                qv, qparts = parse_amount_expression(pm_amt[1], domain='spot')
                                if not qv or not _valid_trade_size(qv) or 'volume_wan' in parsed_multi:
                                    ok_multi = False
                                    break
                                parsed_multi['volume_wan'] = qv
                                if len(qparts) > 1:
                                    parsed_multi['volume_parts_wan'] = qparts
                            elif pm_set:
                                sv = pm_set[1] or pm_set[2]
                                if not sv or not resolve_delivery_date(sv, message.get('message_time')) or 'settlement_raw' in parsed_multi:
                                    ok_multi = False
                                    break
                                parsed_multi['settlement_raw'] = sv
                            elif pm_ex:
                                if 'exercise_flag' in parsed_multi:
                                    ok_multi = False
                                    break
                                parsed_multi['exercise_flag'] = pm_ex[1]
                            elif pm_px is not None:
                                if pm_px[0] in parsed_multi:
                                    ok_multi = False
                                    break
                                parsed_multi[pm_px[0]] = pm_px[1]
                                allow_multi_price = True
                            else:
                                ok_multi = False
                                break
                    if ok_multi and parsed_multi:
                        if _apply_deal_amendment(
                            state, locked_target, message, amendment_results,
                            attribution_level='L2_REPLY_REFERENCE',
                            allow_price_amend=allow_multi_price,
                            **parsed_multi,
                        ):
                            if deal_results is not None:
                                deal_results.append(copy.deepcopy(locked_target))
                            current_items.append(copy.deepcopy(locked_target))
                        if 'DEAL_AMEND' not in intents:
                            intents.append('DEAL_AMEND')
                        attribution_records.append(('L2_REPLY_REFERENCE', f"按明确引用原子修改成交 {locked_target.get('deal_id')}"))
                        return True
                    gate_reasons.append('DEAL_LOCKED')
                    if 'CHAT' not in intents:
                        intents.append('CHAT')
                    attribution_records.append(
                        ('DEAL_LOCKED', f"多字段改成交含锁定项，整体拒绝，成交 {locked_target.get('deal_id')} 未变更")
                    )
                    if seg_rec is not None:
                        seg_rec.speech_act = 'HOLD_CHAT'
                        seg_rec.target_refs.append(locked_target.get('deal_id'))
                    return True
            if (_LOCKED_DEAL_FIELD_AMEND_RE.search(text)
                    and not _PRODUCT_LABEL_RE.search(text)
                    and not _NEW_INQUIRY_VOLUME_RE.search(text)):
                locked_target = ref_deal or _unique_amend_deal(state, message)
                if locked_target is not None:
                    evidence = original_line or text
                    if (_PRODUCT_AMEND_NON_ASSERTIVE.search(evidence) or QUESTION_MARKER_RE.search(evidence)
                            or CONDITIONAL_RE.search(evidence) or _AMEND_REFUSAL.search(evidence)):
                        gate_reasons.append('HOLD_CHAT')
                        return True
                    single_price = _parse_explicit_price_amend(text) if ref_deal is locked_target else None
                    if single_price is not None:
                        p_key, p_val = single_price
                        amended = _apply_deal_amendment(
                            state,
                            locked_target,
                            message,
                            amendment_results,
                            attribution_level='L2_REPLY_REFERENCE',
                            allow_price_amend=True,
                            **{p_key: p_val},
                        )
                        if amended and deal_results is not None:
                            deal_results.append(copy.deepcopy(locked_target))
                        current_items.append(copy.deepcopy(locked_target))
                        if 'DEAL_AMEND' not in intents:
                            intents.append('DEAL_AMEND')
                        attribution_records.append(
                            ('L2_REPLY_REFERENCE', f"按明确成交单引用修改成交 {locked_target.get('deal_id')} 价格为 {p_val}")
                        )
                        if seg_rec is not None:
                            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                            seg_rec.target_refs.append(locked_target.get('deal_id'))
                            seg_rec.written_fields.append(p_key)
                        return True
                    gate_reasons.append('DEAL_LOCKED')
                    if 'CHAT' not in intents:
                        intents.append('CHAT')
                    attribution_records.append(
                        ('DEAL_LOCKED', f"成交 {locked_target.get('deal_id')} 的债券、价格（无引用时）、交易方向不可修改")
                    )
                    if seg_rec is not None:
                        seg_rec.speech_act = 'HOLD_CHAT'
                        seg_rec.target_refs.append(locked_target.get('deal_id'))
                    return True
            return False
        new_settle = (settle_m.group(1) or settle_m.group(2) or '').strip(' ：:，,。')
        if not new_settle or not re.search(r'\d|今|明|后', new_settle):
            return False
        target = _unique_amend_deal(state, message)
        if target is None:
            return False
        if not resolve_delivery_date(new_settle, message.get('message_time')):
            # 只接单独且完整的清算词。未通过整句校验的其他操作不能成为清算字段尾注。
            issues.append({'message_id':message['message_id'],'code':'DEAL_AMEND_TARGET_CONFLICT'})
            gate_reasons.append('DEAL_LOCKED')
            intents.append('CHAT')
            return True
        amended = _apply_deal_amendment(
            state,
            target,
            message,
            amendment_results,
            volume_wan=None,
            settlement_raw=new_settle,
            exercise_flag=None,
            counterparty_name=None,
            attribution_level='L2_REPLY_REFERENCE',
        )
        if amended and deal_results is not None:
            deal_results.append(copy.deepcopy(target))
        current_items.append(copy.deepcopy(target))
        if 'DEAL_AMEND' not in intents:
            intents.append('DEAL_AMEND')
        attribution_records.append(('L2_REPLY_REFERENCE', f"按明确改口修改成交 {target.get('deal_id')} 的清算为 {new_settle}" + ('' if amended else '（与原值相同）')))
        if seg_rec is not None:
            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            seg_rec.target_refs.append(target.get('deal_id'))
            seg_rec.written_fields.append('settlement_raw')
        return True
    name = (renamed.group(1) or renamed.group(2) or '').strip(' ：:，,。')
    if not name or name.lower() in _CP_RENAME_REJECT or not re.search(r'[A-Za-z\u4e00-\u9fff]', name):
        return False
    target = _unique_amend_deal(state, message)
    if target is None and _PREVIOUS_TRADE_RE.search(text) and not (
            _build_reference_context(state, message)['has_reference'] or message.get('target_quote_id')):
        previous = _implicit_amend_candidates(state, message, text)
        if len(previous) == 1:
            target = previous[0]
    if target is None:
        if _live_deals(state) and re.search(_CP_LABEL, rename_text):
            gate_reasons.append('DEAL_LOCKED')
            issues.append({'message_id': message['message_id'], 'code': 'DEAL_COUNTERPARTY_CONFLICT',
                           'reason': '不能修改交易机构，未定位到唯一成交'})
            return True
        return False
    current = target['fields']
    session_org = _dialog_institution(message)
    if (not re.fullmatch(r'[\u4e00-\u9fffA-Za-z0-9（）()·.&_\-]{2,100}',name)
            or re.search(r'清算|交割|产品户|数量|金额|收益率|净价|全价|(?:改|调整|更正|更改|换)(?:量|为|成|到)|[0-9](?:万|亿)',name)):
        # 只有单独的机构名称能补全联系人占位。后续改量、改价等语句不能拼入机构槽。
        issues.append({'message_id':message['message_id'],'code':'DEAL_AMEND_TARGET_CONFLICT'})
        gate_reasons.append('DEAL_LOCKED')
        intents.append('CHAT')
        return True
    if (not role_change and current.get('counterparty_from_session')
            and _counterparty_names_compatible(session_org, _norm_cp_name(name))):
        # 会话兜底值可能只是联系人姓名。首个明确机构可以补齐来源，不能覆盖已确定的机构。
        if _apply_deal_amendment(
            state, target, message, amendment_results, counterparty_name=name,
            attribution_level='L2_REPLY_REFERENCE',
        ):
            if deal_results is not None:
                deal_results.append(copy.deepcopy(target))
            current_items.append(copy.deepcopy(target))
            if 'DEAL_AMEND' not in intents:
                intents.append('DEAL_AMEND')
            attribution_records.append(('L2_REPLY_REFERENCE', '将会话占位补齐为明确的交易对手机构'))
        return True
    # 已有会话的交易机构固定。对手产品换户走上方按角色定位的产品修改入口。
    gate_reasons.append('DEAL_LOCKED')
    if _norm_cp_name(name) != _norm_cp_name(target['fields'].get('counterparty_name')):
        issues.append({'message_id': message['message_id'], 'code': 'DEAL_COUNTERPARTY_CONFLICT',
                       'target_ref': target['deal_id'], 'reason': '同一会话不能修改交易对手机构'})
    attribution_records.append(('UNRESOLVED', '保留原交易对手机构'))
    return True


def _party_after_account_change(fields, party, account, value, previous=None, current=None):
    """买卖方留原文户名。产品列独立使用标准名，机构和历史凭证不随之重写。"""
    raw = fields.get(party)
    old = fields.get(account)
    shown = _account_mention(value, (current or {}).get(account))
    prior = _account_mention(old, (previous or {}).get(account))
    if not raw or raw in ('【】', '待定', '待补') or raw in (old, prior):
        return shown
    # 只替换完整尾部户名。前缀机构也可能包含同样的简称。
    for token in (prior, old):
        if not token:
            continue
        pos = raw.rfind(token)
        if pos >= 0 and raw[pos + len(token):].strip() in ('', ')', '）', '】'):
            return raw[:pos] + shown + raw[pos + len(token):]
    return raw


def _apply_deal_amendment(
    state: dict,
    deal: dict,
    message: dict,
    amendment_results: list[dict],
    *,
    volume_wan: float | None = None,
    settlement_raw: str | None = None,
    exercise_flag: str | None = None,
    counterparty_name: str | None = None,
    attribution_level: str,
    seller_raw: str | None = None,
    buyer_raw: str | None = None,
    our_account_raw: str | None = None,
    counterparty_account_raw: str | None = None,
    agreement_no: str | None = None,
    confirmation_ticket: dict | None = None,
    product_evidence: dict | None = None,
    volume_parts_wan: list | None = None,
    yield_pct: float | None = None,
    net_price: float | None = None,
    full_price: float | None = None,
    allow_price_amend: bool = False,
) -> bool:
    """只在已经授权的改成交上动用。债券、交易方向始终保持原值；价格仅在明确引用成交单改价时放行。"""
    if not _deal_on_message_day(state, deal, message) and _reply_targets_deal(state, message) is not deal:
        return False
    state.pop('pending_deal_amend_id', None)
    state.pop('pending_deal_product_role', None)
    if volume_wan is not None and not _valid_trade_size(volume_wan):
        return False
    before = copy.deepcopy(deal.get('fields') or {})
    if agreement_no and before.get('agreement_no') not in (None, '', agreement_no):
        return False
    if counterparty_name and _opposite_institution_conflict(before, {
        'counterparty_name': counterparty_name, 'counterparty_account_raw': counterparty_account_raw,
    }, message):
        return False
    fields = deal.setdefault('fields', {})
    if agreement_no and not fields.get('agreement_no'):
        fields['agreement_no'] = agreement_no
    if volume_wan is not None:
        fields['volume_wan'] = volume_wan
        vol_changed = not _num_close(volume_wan, before.get('volume_wan'))
        if vol_changed or volume_parts_wan:
            _set_size_parts(fields, volume_parts_wan)
        for alloc_key in ('account_allocations', 'counterparty_account_allocations'):
            allocations = fields.get(alloc_key) or []
            if len(allocations) == 1 and _num_close(allocations[0].get('volume_wan'), before.get('volume_wan')):
                allocations[0]['volume_wan'] = volume_wan
            elif allocations and vol_changed:
                if alloc_key == 'account_allocations':
                    fields[alloc_key] = []
                else:
                    fields.pop(alloc_key, None)
        if vol_changed:
            fields.pop('unassigned_account_allocations', None)
    # 同一张回执重发不重算相对日期，只有明确改清算时才重新以本轮发言日为基准。
    if settlement_raw and (settlement_raw != before.get('settlement_raw') or confirmation_ticket is None):
        old_sk = _norm_settlement_key(before.get('settlement_raw'), _deal_message_time(state, deal) or message.get('message_time'))
        new_sk = _norm_settlement_key(settlement_raw, message.get('message_time'))
        delivery = (resolve_delivery_date(settlement_raw, message.get('message_time')) or {}).get('delivery_date')
        same_settle = bool(delivery == before.get('delivery_date') and (
            settlement_raw == before.get('settlement_raw')
            or old_sk and new_sk and old_sk == new_sk and old_sk[0] is not None and old_sk[1] is not None
        ))
        if not same_settle:
            fields['settlement_raw'] = settlement_raw
            fields['clearing_time'] = settlement_raw
            enrich_delivery_date_fields(fields, message.get('message_time'))
    if exercise_flag and exercise_flag != before.get('exercise_flag'):
        fields['exercise_flag'] = exercise_flag
        fields['exercise_type'] = exercise_flag
        fields['is_exercise'] = True if exercise_flag == '行权' else (False if exercise_flag == '到期' else None)
    if seller_raw:
        fields['seller_raw'] = seller_raw
    if buyer_raw:
        fields['buyer_raw'] = buyer_raw
    side = fields.get('our_direction')
    if our_account_raw:
        fields['our_account_raw'] = our_account_raw
        if side in ('bid', 'ofr') and not (buyer_raw if side == 'bid' else seller_raw):
            party = 'buyer_raw' if side == 'bid' else 'seller_raw'
            fields[party] = _party_after_account_change(
                before, party, 'our_account_raw', our_account_raw, deal.get('product_evidence'), product_evidence,
            )
        if fields.get('account_allocations') and before.get('our_account_raw') != our_account_raw:
            fields['account_allocations'] = [{'account': our_account_raw, 'volume_wan': fields.get('volume_wan')}]
            fields['account_allocation_message_id'] = message['message_id']
    if counterparty_name and not counterparty_account_raw:
        counterparty_account_raw = _ticket_product(counterparty_name, extract_identity_profile(message, state))
    if counterparty_account_raw:
        fields['counterparty_account_raw'] = counterparty_account_raw
        # 只改户名时保留机构及其来源。口头单的会话占位仍允许后续回执明确机构。
        if side in ('bid', 'ofr') and not (seller_raw if side == 'bid' else buyer_raw):
            party = 'seller_raw' if side == 'bid' else 'buyer_raw'
            fields[party] = _party_after_account_change(
                before, party, 'counterparty_account_raw', counterparty_account_raw, deal.get('product_evidence'), product_evidence,
            )
        if fields.get('counterparty_account_allocations') and before.get('counterparty_account_raw') != counterparty_account_raw:
            fields['counterparty_account_allocations'] = [{'account': counterparty_account_raw, 'volume_wan': fields.get('volume_wan')}]
    elif counterparty_name and counterparty_name != before.get('counterparty_name'):
        fields.pop('counterparty_account_raw', None)
        fields.pop('counterparty_account_allocations', None)
    if counterparty_name:
        fields['counterparty_name'] = counterparty_name
        if before.get('counterparty_from_session') or before.get('counterparty_name') != counterparty_name:
            fields['counterparty_from_session'] = False
        if not seller_raw and not buyer_raw and not counterparty_account_raw:
            our_dir = fields.get('our_direction')
            if our_dir == 'bid':
                fields['seller_raw'] = counterparty_name
            elif our_dir == 'ofr':
                fields['buyer_raw'] = counterparty_name
    if allow_price_amend:
        if yield_pct is not None and 0.3 <= float(yield_pct) <= 15.0:
            fields['yield_pct'] = float(yield_pct)
        if net_price is not None and 10.0 <= float(net_price) <= 500.0:
            fields['net_price'] = float(net_price)
        if full_price is not None and 10.0 <= float(full_price) <= 500.0:
            fields['full_price'] = float(full_price)
        if any(v is not None for v in (yield_pct, net_price, full_price)):
            pf_new, _pv_new, pdisp_new = format_deal_price_display(
                fields.get('yield_pct'),
                net_price=fields.get('net_price'),
                full_price=fields.get('full_price'),
            )
            fields['price_form'] = pf_new
            fields['price_display'] = pdisp_new
    allowed_keys = (
        _DEAL_AMEND_KEYS | {'yield_pct', 'net_price', 'full_price', 'price_form', 'price_display'}
        if allow_price_amend
        else _DEAL_AMEND_KEYS
    )
    for key, value in before.items():
        if key not in allowed_keys:
            fields[key] = copy.deepcopy(value)
    changed = any(fields.get(key) != before.get(key) for key in allowed_keys)
    # 同级回单不再推进确认链，但仍可依据一致的同型价格补齐其他空缺价型。
    # 与清算、产品等合成一次修订，封存时再按原始价格核验，绝不开放通用改价。
    if (confirmation_ticket and confirmation_ticket.get('our_direction') in ('bid', 'ofr')
            and confirmation_ticket['our_direction'] == before.get('our_direction')
            and _num_close(before.get('volume_wan'), confirmation_ticket.get('volume_wan'))
            and _supplement_ticket_prices(fields, confirmation_ticket)):
        state.setdefault('_deal_confirm_allow', []).append(deal['deal_id'])
        changed = True
    if not changed:
        deal['fields'] = before
        return False
    if product_evidence:
        deal.setdefault('product_evidence', {}).update(product_evidence)
    deal['version'] = int(deal.get('version') or 1) + 1
    deal['updated_message_id'] = message.get('message_id')
    state.setdefault('_deal_amend_allow', []).append(deal.get('deal_id'))
    if allow_price_amend:
        state.setdefault('_deal_price_amend_allow', []).append(deal.get('deal_id'))
    _link_message_entity(state, message['message_id'], deal['deal_id'])
    inq = _restore_booked_inquiry(state, deal.get('inquiry_id'))
    if (counterparty_name and before.get('counterparty_from_session') and not fields.get('counterparty_from_session')
            and inq and inq['fields'].get('counterparty_institution_from_session')):
        # 原来仅有会话联系人，首次补齐这一方的真实机构，同步身份，不改原议价和产品户。
        inq['fields'].update(counterparty_institution_raw=counterparty_name,
                             counterparty_institution_from_session=False)
    # 成交后改户和清算只写成交版本，不反写原询价或生成一次询价变更。
    # 改量只变这一笔成交。询价结束时的量、成交前快照和其他单据不参与计算。
    old_v, new_v = before.get('volume_wan'), fields.get('volume_wan')
    if new_v is not None and not _num_close(old_v, new_v):
        deal['volume_revision_message_id'] = message['message_id']
        if inq is not None:
            if deal.get('reserved_volume_wan') is not None:
                deal['reserved_volume_wan'] = new_v
            elif (deal.get('credited_volume_wan') or
                  (deal.get('credited_volume_wan') is None and (deal.get('confirmation_stage') == 'broker_ticket'
                   or (deal.get('confirmation_stage') in ('oral_done','summary_ticket')
                       and inq['fields'].get('filled_volume_wan') and not inq.get('closed_deal_ids')
                       and _deal_for_inquiry(state, inq) is deal)))):
                deal['credited_volume_wan'] = new_v
            _sync_closed_size(inq, deal, message['message_id'])
    _record_amendment(
        state,
        amendment_results,
        target_type='deal',
        entity=deal,
        before_fields=before,
        after_fields=fields,
        attribution_level=attribution_level,
        raw_tokens={key: (fields.get(key), None) for key in ('our_account_raw', 'counterparty_account_raw')},
        message_id=str(message.get('message_id') or ''),
    )
    return True


def _quote_fields_for_inquiry(quote: dict) -> dict:
    """行情单侧尾量只表示市场可供量，保留其原来在对话中的未报量语义。"""
    fields = quote['fields']
    side = quote.get('market_volume_only_side')
    if side not in ('bid', 'ofr'):
        return fields
    return {**fields, side + '_volume_wan': None, side + '_volume_parts_wan': [], 'volume_wan': None}


_LOT_POSITION = re.compile(r'第\s*(\d+|[一二两三四五六七八九十]{1,3})\s*(笔|档)')


def _take_stated_lot(text):
    """完整的单档承接动作。只有‘点’或‘要’时仍保留后续确认步骤。"""
    position = _LOT_POSITION.search(text)
    if not position or position[2] != '档':
        return False
    verb = text[:position.start()] + text[position.end():]
    return bool(re.fullmatch(r'(?:我方|我)?\s*(?:点|拿|要|收)(?:了|吧|啦|一下)?[!！。~～]*', verb.strip()))


def _select_volume_lot(state, anchor, order, side, text):
    """同价但不同条件的分项只能承接一档。None 表示普通盘口，空字典表示选择冲突。"""
    f = (order or {}).get('fields') or {}
    qid = f.get('counter_market_quote_id') or (anchor or {}).get('last_quote_id')
    position = _LOT_POSITION.search(text)
    if position and (len(position[1]) > 4 or _LOT_POSITION.search(text, position.end())):
        return {}
    if not qid:
        return {} if position and position[2] == '档' else None
    book = next((q for q in reversed(state['quotes']) if q['quote_id'] == qid), None)
    fields = (book or {}).get('fields') or {}
    lots = (fields.get('volume_lots') or {}).get(side)
    if not lots:
        if position and position[2] == '档' and _collective_count(position[1]) != 1:
            return {}
        return None
    if (book.get('status') != 'active' or qid in _closed_quote_ids(state)
            or order and (qid not in order.get('related_quote_ids', ())
                          or book.get('updated_message_id') != f.get('counter_market_source_message_id'))):
        return {}
    tag = re.search(r'行权(?!日)|到期(?!日)', text)
    price = re.search(r'净价|全价|收益率', text)
    choices = lots if position or tag or price else lots[:1]
    if position:
        index = _collective_count(position[1])
        choices = lots[index-1:index] if index else []
    if tag:
        choices = [row for row in choices if row.get('exercise_flag') == tag[0]]
    if price:
        choices = [row for row in choices if row.get('price_form') == price[0]]
    if len(choices) != 1:
        return {}
    leg = (fields.get('market_prices') or {}).get(side, {})
    value = leg.get('value', fields.get(side + '_yield_pct'))
    if value is None or leg.get('risk'):
        return {}
    form = choices[0].get('price_form') or {'N': '净价', 'F': '全价'}.get(leg.get('kind'), '收益率')
    return dict(choices[0], price=value, price_form=form, selection={
        'quote_id': qid, 'version': book['version'], 'side': side, 'ordinal': lots.index(choices[0]) + 1,
    })


def _confirmation_direction(state, message, anchor, order, text, direction, prices):
    """成交前仅用当前动作、有效询价或同一张有效盘口确定方向。数量不用于反推方向。"""
    fields = (order or {}).get('fields') or {}
    established = fields.get('our_direction') if fields.get('our_direction_source') != 'default_bid' else None
    action = _our_deal_word_direction(text)
    opposite = {'bid': 'ofr', 'ofr': 'bid'}
    if message.get('message_direction') == 'received':
        action = opposite.get(action)
        # 对手逐笔复述我方已出价的 BID/OFR 并报成交。只认原侧明确、同价型且同价的委托，
        # 不能从相反的行动词、缺省方向或盘口上的任意一腿倒推。
        if (not action and established in opposite and direction == opposite[established]
                and order.get('our_participated') and re.search(r'(?<![a-z])(?:bid|ofr|offer)(?![a-z])', text, re.I)
                and not _separate_side_statement(text, fields, message)
                and not _LOT_POSITION.search(text) and any(p is not None for p in prices)
                and all(p is None or _num_close(p, fields.get(k)) for k, p in zip(_OFFER_PRICE_KEYS, prices))):
            return established, None
    specified = {v for v in (direction, established, action) if v in opposite}
    if len(specified) > 1:
        return None, 'OUR_DIRECTION_CONFLICT'
    if specified:
        return next(iter(specified)), None

    qid = fields.get('counter_market_quote_id') or (anchor or {}).get('last_quote_id')
    if not qid or not _can_supplement_exercise(state, message, qid) or qid in _closed_quote_ids(state):
        return None, 'DEAL_DIRECTION_UNRESOLVED'
    quote = next(q for q in state['quotes'] if q['quote_id'] == qid)
    if (quote.get('message_direction') != 'received' or quote.get('reference_only')
            or not _matches_anchor(quote, anchor)
            or (order and (qid not in (order.get('related_quote_ids') or ())
                or quote.get('updated_message_id') != fields.get('counter_market_source_message_id')))):
        return None, 'DEAL_DIRECTION_UNRESOLVED'
    # 先按价格的计价方式定位腿，再核对档号和行权条件。两侧都能满足时不默选 OFR。
    book = quote['fields']
    position = _LOT_POSITION.search(text)
    condition = re.search(r'行权(?!日)|到期(?!日)', text)
    matches = []
    for side in opposite:
        leg = (book.get('market_prices') or {}).get(side) or {}
        price = leg.get('value', book.get(side + '_yield_pct'))
        if price is None or leg.get('risk'):
            continue
        slot = {'N': 1, 'F': 2}.get(leg.get('kind'), 0)
        if any(value is not None and (idx != slot or not _num_close(price, value))
               for idx, value in enumerate(prices)):
            continue
        if position or (condition and book.get('volume_lots')):
            selected = _select_volume_lot(state, anchor, order, side, text)
            if selected == {} or (selected is None and (condition or not position or _collective_count(position[1]) != 1)):
                continue
        matches.append(side)
    if len(matches) == 1:
        return opposite[matches[0]], None
    return None, 'DEAL_VOLUME_CONFLICT' if position and not matches else 'DEAL_DIRECTION_UNRESOLVED'


def _blocked_price_leg(quote, side, issues):
    if not quote:
        return False
    prices = quote.get('fields', {}).get('market_prices') or {}
    if not prices:
        return False
    leg = prices.get(side, {})
    if not leg.get('risk') and leg.get('value') is not None:
        return False
    if leg.get('kind') == 'Z' and not any(t.get('risk') for t in prices.values()):
        return False
    code = leg.get('risk') or 'QUOTE_PRICE_FORM_UNKNOWN'
    issues.append(
        {
            'code': code,
            'source': 'quote_price',
            'field': side + '_price',
            'quote_id': quote.get('quote_id'),
            'target_ref': quote.get('quote_id') or quote.get('mention_source'),
            'side': side,
            'reason': '这侧没有可承接的确定报价，请先澄清价格。',
        }
    )
    return True


def _closed_quote_ids(state: dict) -> set[str]:
    """已结案的原报价只供追溯，重新报价须取得独立编号。"""
    return {
        qid
        for i in state.get('inquiries', [])
        if _is_focus_closed(state, i)
        for qid in i.get('related_quote_ids') or []
    }


def _can_supplement_exercise(state: dict, message: dict, quote_id: str | None) -> bool:
    """只有本交易日仍可用的盘口才能独立承接行权说明。"""
    quote = next((q for q in state.get('quotes', []) if q.get('quote_id') == quote_id), None)
    if not quote or quote.get('status') != 'active':
        return False
    source_id = quote.get('updated_message_id') or quote.get('source_message_id')
    source = (state.get('sources') or {}).get(source_id) or {}
    if source.get('withdrawn') or _business_date(source) != _business_date(message):
        return False
    posted = _message_epoch_hours(source.get('message_time'))
    now = _message_epoch_hours(message.get('message_time'))
    return posted is not None and now is not None and 0 <= now - posted <= _SPOT_IDLE_HOURS


def _counter_book_leg_for_reply(state, message, inq, side, rate, *, named, refs):
    """无方向询价收到明确单边报率时，核对原有双边盘。同一腿的价和量必须来自同一张有效报价。"""
    fields = inq['fields']
    qid = fields.get('counter_market_quote_id')
    sender = message.get('sender_id')
    if (not qid or qid not in (inq.get('related_quote_ids') or ())
            or side not in ('bid', 'ofr') or not sender or inq.get('counterparty_sender_id') not in (None, '', sender)
            or (refs and qid not in refs and inq['inquiry_id'] not in refs)
            or (not named and not refs and state.get('focus_inquiry_id') != inq['inquiry_id'])):
        return None
    code, name, market = fields.get('bond_code'), fields.get('bond_name'), fields.get('market')
    # 焦点不能消除同券多笔询价的歧义，原始盘口也不能来自其他交易员或已结案的报价。
    live = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
    if any(i is not inq and _inquiry_matches_bond(i, code, name, market) for i in live):
        return None
    closed = _closed_quote_ids(state)
    competing = set() if named or refs else {
        ref for other in live if other is not inq for ref in other.get('related_quote_ids') or ()
    }
    book = None
    for quote in state.get('quotes') or ():
        if (quote.get('status') != 'active' or quote.get('message_direction') != 'received'
                or quote.get('sender_id') != sender or quote['quote_id'] in closed):
            continue
        source_id = quote.get('updated_message_id') or quote.get('source_message_id')
        source = (state.get('sources') or {}).get(str(source_id)) or {}
        if (not source_id or source_id == message.get('message_id') or source.get('withdrawn')
                or _business_date(source) != _business_date(message)):
            continue
        qf = quote['fields']
        if not _inquiry_matches_bond(quote, code, name, market):
            # 对手未点券时，另一笔在谈券也有同侧同价，不能只因当前焦点就取量。
            if quote['quote_id'] in competing and _num_close(qf.get(side + '_yield_pct'), rate):
                return None
            continue
        if quote['quote_id'] != qid or source_id != fields.get('counter_market_source_message_id'):
            return None
        book = qf
    if not book or book.get('quote_side') != 'bilateral' or not _num_close(book.get(side + '_yield_pct'), rate):
        return None
    prices = book.get('market_prices') or {}
    leg = prices.get(side) or {}
    if prices and (leg.get('risk') or leg.get('kind') != 'Y' or not _num_close(leg.get('value'), rate)):
        return None
    return book


def _open_or_update_inquiry_from_sent_quote(
    state: dict,
    q_entity: dict,
    message: dict,
    current_items: list[dict],
    *,
    preferred_direction: str | None = None,
    append_to_current: bool = True,
    allow_multi_lot: bool = False,
) -> dict | None:
    """只服务拍板路径（批量承接『这几只都收了』或针对对手盘口直接说『给我吧/给你吧/点吧』时，从行情建立会话询价单）。"""
    qf = _quote_fields_for_inquiry(q_entity)
    qid = q_entity.get('quote_id')
    from_mention = bool(q_entity.get('mention_source'))
    if not from_mention and (not qid or q_entity.get('status') != 'active' or qid in _closed_quote_ids(state)):
        return None
    anchor_key = _bond_key(qf.get('bond_code'), qf.get('bond_name'))
    live = [
        i for i in _active_inquiries(state)
        if not _is_focus_closed(state, i) and _inquiry_matches_bond(i, qf.get('bond_code'), qf.get('bond_name'), qf.get('market'))
    ]
    related = [i for i in live if qid and qid in (i.get('related_quote_ids') or [])]
    if len(related) > 1:
        return None
    existing = related[0] if related else None
    if (not existing and not allow_multi_lot and len(live) == 1 and not message.get('target_quote_id')
            and not _build_reference_context(state, message)['has_reference']):
        existing = live[0]

    if preferred_direction in ('bid', 'ofr'):
        inferred_dir = preferred_direction
    elif (existing is not None and existing['fields'].get('our_direction') in ('bid', 'ofr')
          and existing['fields'].get('our_direction_source') != 'default_bid'):
        inferred_dir = existing['fields']['our_direction']
    elif qf.get('quote_side') == 'ofr':
        inferred_dir = 'bid'
    elif qf.get('quote_side') == 'bid':
        inferred_dir = 'ofr'
    else:
        inferred_dir = None

    # R3: 绝不用 valuation_cnbd 兜底当报价收益率
    if inferred_dir == 'bid':
        target_yield = qf.get('ofr_yield_pct') if qf.get('ofr_yield_pct') is not None else (qf.get('bid_yield_pct') if qf.get('bid_yield_pct') is not None else qf.get('yield_pct'))
        target_vol = qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None else (qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else qf.get('volume_wan'))
        counter_y = qf.get('ofr_yield_pct') if qf.get('ofr_yield_pct') is not None else target_yield
        counter_v = qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None else target_vol
    elif inferred_dir == 'ofr':
        target_yield = qf.get('bid_yield_pct') if qf.get('bid_yield_pct') is not None else (qf.get('ofr_yield_pct') if qf.get('ofr_yield_pct') is not None else qf.get('yield_pct'))
        target_vol = qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else (qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None else qf.get('volume_wan'))
        counter_y = qf.get('bid_yield_pct') if qf.get('bid_yield_pct') is not None else target_yield
        counter_v = qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else target_vol
    else:
        target_yield = qf.get('yield_pct')
        target_vol = qf.get('volume_wan')
        counter_y = target_yield
        counter_v = target_vol

    selected_side = ('ofr' if inferred_dir == 'bid' else 'bid') if inferred_dir in ('bid', 'ofr') else None
    if qf.get('volume_lots'):
        chosen = (qf['volume_lots'].get(selected_side) or [{}])[0]
        qf = dict(qf, exercise_flag=chosen.get('exercise_flag'))
        target_vol = counter_v = qf.get(selected_side + '_volume_wan') if selected_side else None
    selected = (qf.get('market_prices') or {}).get(selected_side) if selected_side else None
    if selected:
        target_yield = counter_y = selected['value'] if selected.get('kind') == 'Y' else None
        target_vol = counter_v = qf.get(selected_side + '_volume_wan')
        qf = dict(qf)
        qf['net_price'] = selected['value'] if selected.get('kind') == 'N' else None
        qf['full_price'] = selected['value'] if selected.get('kind') == 'F' else None
    if from_mention:
        # 明确的后续承接只表达本方意向。对手价、对手量及正式盘口均须有独立的对方来源。
        counter_y = counter_v = None
    if existing is None:
        inq_id = _alloc_id(state, 'inquiry', 'si')
        created_by_our = (message.get('message_direction') == 'sent')
        inq = {
            'inquiry_id': inq_id,
            'business_quote_id': 'sqi-' + inq_id.split('-', 1)[1],
            'related_quote_ids': [qid] if qid else [],
            'version': 1,
            'status': 'inquiring',
            'created_by_our': created_by_our,
            'our_participated': created_by_our,
            'created_message_id': message['message_id'],
            'updated_message_id': message['message_id'],
            'updated_turn_seq': state.get('turn_seq', 0),
            'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
            'source_message_ids': [message['message_id']],
            'counterparty_sender_id': (message.get('sender_id') if not created_by_our else (q_entity.get('sender_id') if q_entity.get('message_direction') == 'received' else None)),
            'last_proposer': 'our',
            'firm_counter_yield_pct': counter_y,
            'fields': {
                'bond_code': qf.get('bond_code'),
                'market': qf.get('market'),
                'bond_name': qf.get('bond_name'),
                'tenor_raw': qf.get('tenor_raw'),
                'our_direction': inferred_dir,
                'yield_pct': target_yield,
                'counter_yield_pct': counter_y,
                'volume_wan': target_vol,
                'counter_volume_wan': counter_v,
                'filled_volume_wan': 0.0,
                'remaining_volume_wan': target_vol,
                'net_price': qf.get('net_price'),
                'full_price': qf.get('full_price'),
                'our_price_form': '净价' if (qf.get('net_price') is not None and target_yield is None) else '收益率',
                'counter_price_form': '净价' if (qf.get('net_price') is not None and counter_y is None) else '收益率',
                'exercise_flag': qf.get('exercise_flag'),
                'settlement_raw': qf.get('settlement_raw'),
                'our_account_raw': None,
                'account_allocations': [],
                'counterparty_institution_raw': message.get('counterparty_name'),
                'counterparty_institution_from_session': bool(message.get('counterparty_name')),
                'broker_raw': qf.get('broker_raw'),
                'price_notation': qf.get('price_notation') or ('NET_PRICE' if (qf.get('net_price') is not None and target_yield is None) else 'ABSOLUTE'),
                'raw_price_token': qf.get('raw_price_token'),
                'anchor_yield_pct': qf.get('anchor_yield_pct'),
            },
        }
        if from_mention:
            inq['bond_info_source_id'] = q_entity['mention_source']
            if allow_multi_lot:
                inq['bond_info_order_turn'] = state['turn_seq']
        if selected and selected.get('kind') in ('N', 'F'):
            selected_form = '净价' if selected['kind'] == 'N' else '全价'
            inq['fields'].update(
                our_price_form=selected_form,
                counter_price_form=selected_form,
                counter_net_price=None if from_mention else qf['net_price'],
                counter_full_price=None if from_mention else qf['full_price'],
                price_notation='NET_PRICE' if selected['kind'] == 'N' else 'FULL_PRICE',
            )
        _link_inquiry_to_fuzzy_if_candidate(state, inq, anchor_key)
        enrich_delivery_date_fields(inq['fields'], message.get('message_time'))
        _stamp_counter_market(inq, q_entity, state)
        _enrich_inquiry_bid_ofr_highlight(inq)
        state['inquiries'].append(inq)
        if append_to_current:
            current_items.append(copy.deepcopy(inq))
        _set_focus(state, inq_id)
        _link_message_entity(state, message['message_id'], inq_id)
        _upsert_bond_anchor(
            state,
            bond_code=qf.get('bond_code'),
            market=qf.get('market'),
            bond_name=qf.get('bond_name'),
            inquiry_id=inq_id,
            message_id=message['message_id'],
        )
        return inq

    if qid and qid not in existing['related_quote_ids']:
        existing['related_quote_ids'].append(qid)
    ef = existing['fields']
    if (ef.get('our_direction') not in ('bid', 'ofr') or ef.get('our_direction_source') == 'default_bid') and inferred_dir:
        ef['our_direction'] = inferred_dir
        ef.pop('our_direction_source', None)
    if ef.get('counter_yield_pct') is None and counter_y is not None:
        ef['counter_yield_pct'] = counter_y
    if ef.get('counter_volume_wan') is None and counter_v is not None:
        ef['counter_volume_wan'] = counter_v
    if ef.get('yield_pct') is None and target_yield is not None:
        ef['yield_pct'] = target_yield
    if ef.get('volume_wan') is None and target_vol is not None:
        ef['volume_wan'] = target_vol
        ef['remaining_volume_wan'] = max(0.0, target_vol - (ef.get('filled_volume_wan') or 0.0))
    existing['updated_message_id'] = message['message_id']
    existing['updated_turn_seq'] = state.get('turn_seq', 0)
    existing['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time')) or existing.get('updated_epoch_hours')
    if message['message_id'] not in existing['source_message_ids']:
        existing['source_message_ids'].append(message['message_id'])
    _enrich_inquiry_bid_ofr_highlight(existing)
    if append_to_current:
        current_items.append(copy.deepcopy(existing))
    _set_focus(state, existing['inquiry_id'])
    _link_message_entity(state, message['message_id'], existing['inquiry_id'])
    return existing


def _active_echo_terms(state, inquiry):
    """只认当前询价关联的对手复述。后续对手改价、另报价、失效档位不能沿用。"""
    f = inquiry['fields']
    qid = f.get('counter_market_quote_id')
    if (not qid or f.get('our_direction') != 'ofr' or inquiry.get('last_proposer') != 'counter'
            or qid not in (inquiry.get('related_quote_ids') or ()) or _is_focus_closed(state, inquiry)):
        return None
    q = next((x for x in reversed(state['quotes']) if x.get('quote_id') == qid), None)
    if not q or q.get('status') != 'active':
        return None
    terms = q['fields']
    if (terms.get('echo_of_message_id') and terms.get('quote_side') == 'bid' and terms.get('bid_volume_wan')
            and f.get('counter_volume_wan')
            and all(f.get(k) == f.get('counter_' + k) == terms.get(k) for k in _OFFER_PRICE_KEYS)):
        return terms
    return None


def _separate_side_statement(raw, quote, message):
    """自行买卖、第三方代报或独立行动不能作为对手复述本方报价的依据。"""
    if quote.get('bond_name'):
        raw = raw.replace(quote['bond_name'], ' ', 1)
    if re.search(r'我|本方|另(?:一|外)|也出|另出|代出|想出|主动卖|要出|卖出|不|没|别|撤|转发|同出|更正|改价'
                 r'|(?:也|另|代|想|主动|同)(?:买|收)|买入'
                 r'|(?:本司|本机构|客户|有人|这边|代客|有家|对家|他家|对方|机构|银行|券商|证券|基金|信托|资管|理财|保险|公司)'
                 r'(?:也|还|想|要|在|能|可以|\s){0,6}(?:出|卖|ofr|offer|买|收|bid)', raw, re.I):
        return True
    for name in (_dialog_institution(message), message.get('counterparty_name'), message.get('counterparty_remark')):
        if name and re.search(re.escape(str(name)) + r'\s*(?:也|要|可|能|在)?(?:出|卖|ofr|offer|买|收|bid)', raw, re.I):
            return True
    return False


def _counter_offer_echo(state, message, quote):
    """对手在同一私聊复述我方在谈卖价时，复述的量属于其买盘。保留原文与我方报价来源。"""
    if (quote.get('quote_side') != 'ofr' or not _is_counter_directed_single_quote(state, message, quote, '')
            or message.get('target_quote_id') or _build_reference_context(state, message)['has_reference']
            or _separate_side_statement(message.get('raw_text') or '', quote, message)):
        return quote
    candidates = [
        i for i in _active_inquiries(state)
        if not _is_focus_closed(state, i) and _inquiry_matches_bond(
            i, quote.get('bond_code'), quote.get('bond_name'), quote.get('market'))
    ]
    if len(candidates) != 1:
        return quote
    order = candidates[0]
    f = order['fields']
    prior = _active_echo_terms(state, order)
    request = _market_reply_origin(state, order)
    mid = prior['echo_of_message_id'] if prior else request or order.get('updated_message_id')
    previous = (state.get('sources') or {}).get(mid) or {}
    size = quote['ofr_volume_wan']
    if (f.get('our_direction') != 'ofr' or not order.get('our_participated')
            or (order.get('last_proposer') != 'our' and not prior and not request)
            or order.get('status') not in ('inquiring', 'negotiating')
            or previous.get('withdrawn') or previous.get('message_direction') != 'sent' or not _same_recent_dialog(previous, message)
            or _detect_direction(previous.get('raw_text') or '', 'sent')[0] != 'ofr'
            or _is_trial_price(previous.get('raw_text') or '') or order.get('has_pending_ask')
            or _bond_identity_conflict(f.get('bond_name'), quote.get('bond_name'))
            or (order.get('counterparty_sender_id') and order['counterparty_sender_id'] != message.get('sender_id'))
            or f.get('filled_volume_wan') or (f.get('volume_wan') and size > f['volume_wan'])
            or size <= 0 or not any(f.get(k) == quote[k] for k in _OFFER_PRICE_KEYS if quote.get(k) is not None)):
        return quote
    leg = (quote.get('market_prices') or {}).get('ofr')
    if leg and (leg.get('risk') or leg.get('kind') not in ('N', 'F', 'Y')):
        return quote
    echo = dict(quote, quote_side='bid', echo_of_message_id=mid, reported_side='ofr',
                bid_yield_pct=quote.get('ofr_yield_pct'), ofr_yield_pct=None,
                bid_volume_wan=size, ofr_volume_wan=None,
                bid_volume_parts_wan=quote.get('ofr_volume_parts_wan') or [], ofr_volume_parts_wan=[])
    if leg:
        echo['market_prices'] = {'bid': leg}
    return echo


_INDEPENDENT_OFFER = re.compile(
    r'(?:^(?:同券|这只|这笔|同一只)?|[，,。 ])(?:另问|另报|另起一笔|再报一笔|另算一笔)'
    r'|(?<![不别没])(?:再出|再要|继续出|继续要)(?=\s*(?:\d|(?:bid|ofr|offer)\b))',re.I)


def _opposite_counter_proposal(order,quote):
    """不让新来的同侧单边盘取得旧对侧提案的来源编号。真实复述在此前已换算为对侧。"""
    side = quote.get('quote_side')
    f = order['fields']
    if (side in ('bid', 'ofr') and quote.get('side_source') == 'explicit'
            and f.get('our_direction') == side and f.get('our_direction_source') != 'default_bid'
            and any(f.get('counter_' + k) is not None for k in _OFFER_PRICE_KEYS)):
        return True
    return bool(not order.get('created_by_our') and not order.get('our_participated')
                and f.get('counter_market_quote_side') in ('bid','ofr') and side in ('bid','ofr')
                and side != f['counter_market_quote_side'] and quote.get('side_source')=='explicit')


def _market_reply_origin(state, item):
    """核对上一张回盘的询价、行情和两份版本。主动回价已介入时不得复用原发问。"""
    origin = item.get('market_reply')
    if not origin:
        return None
    terms = item['fields']
    if (item.get('status') != 'negotiating' or item.get('last_proposer') != 'counter'
            or item.get('source_withdrawn') or not origin.get('request')
            or origin.get('version') != item.get('version') or origin.get('mid') != item.get('updated_message_id')
            or origin.get('quote_id') != terms.get('counter_market_quote_id')
            or origin.get('mid') != terms.get('counter_market_source_message_id')):
        return None
    if any(q['quote_id'] == origin.get('quote_id') and q['status'] == 'active'
           and q['version'] == origin.get('quote_version') and q['updated_message_id'] == origin.get('mid')
           for q in state['quotes']):
        return origin['request']
    return None


def _market_reply_to(state, quote):
    """逐券判断首次回盘或原盘口刷新。其他券未发问、发问时间不同，都不影响本券。"""
    eligible = [item for item in _active_inquiries(state) if not _is_focus_closed(state, item)
                and _inquiry_matches_bond(item, quote.get('bond_code'), quote.get('bond_name'), quote.get('market'))]
    if len(eligible) != 1:
        return None
    item = eligible[0]
    if not item.get('created_by_our') or item.get('source_withdrawn'):
        return None
    if (item.get('status') == 'inquiring' and item.get('last_proposer') == 'our'
            and all(item['fields'].get('counter_' + k) is None for k in (*_OFFER_PRICE_KEYS, 'volume_wan'))):
        return item.get('updated_message_id')
    return _market_reply_origin(state, item)


def _ingest_market_quote(
    state: dict,
    q_dict: dict,
    message: dict,
    quote_results: list[dict],
    amendment_results: list[dict],
    current_items: list[dict],
    intents: list[str],
    target_inquiry_ids: list[str] | None = None,
    target_fuzzy_inquiry_ids: list[str] | None = None,
    multi_lot: bool = False,
    independent_market: bool = False,
    market_reply_to: str | None = None,
) -> dict:
    """仅对手方的行情入簿。同券已有活跃询价时同步更新对手报价。"""
    mid = message['message_id']
    direction = message.get('message_direction') or 'received'
    if direction != 'received':
        raise ValueError('COUNTERPARTY_QUOTE_REQUIRED')
    independent = independent_market or bool(_INDEPENDENT_OFFER.search(str(q_dict.get('evidence_text') or '').strip()))
    if not multi_lot and not independent:
        q_dict = _counter_offer_echo(state, message, q_dict)
    bkey = _bond_key(q_dict.get('bond_code'), q_dict.get('bond_name'))

    # 同券逐档独立登记。单条重报必须指向唯一的旧档，不能用最后一张行情替代。
    closed_qids = _closed_quote_ids(state)
    previous = [
        q for q in state['quotes']
        if q.get('status') == 'active' and q.get('sender_id') == message.get('sender_id')
        and q.get('message_direction') == direction
        and (not q_dict.get('market') or not q['fields'].get('market') or q['fields']['market'] == q_dict['market'])
        and mid not in (q.get('source_message_id'), q.get('updated_message_id'))
        and _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name')) == bkey
    ]
    refs = _lot_reference_ids(message, _build_reference_context(state, message))
    grouped = multi_lot or len(previous) > 1 or bool(refs)
    candidates = [] if multi_lot or independent else [q for q in previous if q['quote_id'] not in closed_qids]
    new_side = q_dict.get('quote_side')
    if new_side in ('bid','ofr') and q_dict.get('side_source') == 'explicit':
        candidates = [q for q in candidates if q['fields'].get('quote_side') not in ('bid','ofr')
                      or q['fields']['quote_side']==new_side]
        if candidates:
            protected = {qid for order in _active_inquiries(state) if _opposite_counter_proposal(order, q_dict)
                         for qid in order.get('related_quote_ids') or ()}
            candidates = [q for q in candidates if q['quote_id'] not in protected]
    if refs:
        candidates = [q for q in candidates if _lot_is_referenced(q, refs)]
    elif grouped:
        candidates = [
            q for q in candidates if q['fields'].get('quote_side') == q_dict.get('quote_side')
            and all(q['fields'].get(k) == q_dict.get(k) for k in ('bid_yield_pct', 'ofr_yield_pct', 'net_price', 'full_price'))
        ]
        if len(candidates) > 1:
            candidates = [
                q for q in candidates if all(
                    q['fields'].get(k) == q_dict.get(k) for k in ('bid_volume_wan', 'ofr_volume_wan')
                )
            ]
    prev_quote = candidates[0] if len(candidates) == 1 else None

    clean_fields = _default_quote_fields(**{k: v for k, v in q_dict.items() if k not in ('evidence_text', '_single_tail_side')})
    enrich_delivery_date_fields(clean_fields, message.get('message_time'))
    ev_text = str(q_dict.get('evidence_text') or '')[:200]
    before_q_snapshot = copy.deepcopy(prev_quote['fields']) if prev_quote is not None else {}
    book_side_keys = {
        'quote_side',
        'bid_yield_pct',
        'ofr_yield_pct',
        'bid_volume_wan',
        'ofr_volume_wan',
        'bid_volume_parts_wan',
        'ofr_volume_parts_wan',
        'yield_pct',
        'volume_wan',
        'net_price',
        'full_price',
        'price_notation',
        'raw_price_token',
    }
    if prev_quote is not None and (
        prev_quote['fields'].get('market_prices') != clean_fields.get('market_prices')
        or prev_quote['fields'].get('volume_lots') != clean_fields.get('volume_lots')
        or prev_quote['fields'].get('bid_yield_pct') != clean_fields.get('bid_yield_pct')
        or prev_quote['fields'].get('ofr_yield_pct') != clean_fields.get('ofr_yield_pct')
        or prev_quote['fields'].get('bid_volume_wan') != clean_fields.get('bid_volume_wan')
        or prev_quote['fields'].get('ofr_volume_wan') != clean_fields.get('ofr_volume_wan')
        or prev_quote['fields'].get('net_price') != clean_fields.get('net_price')
        or prev_quote['fields'].get('full_price') != clean_fields.get('full_price')
        or prev_quote['fields'].get('bid_price_yuan') != clean_fields.get('bid_price_yuan')
        or prev_quote['fields'].get('ofr_price_yuan') != clean_fields.get('ofr_price_yuan')
        or prev_quote['fields'].get('echo_of_message_id') != clean_fields.get('echo_of_message_id')
    ):
        before_q = copy.deepcopy(prev_quote['fields'])
        if before_q.get('volume_lots') != clean_fields.get('volume_lots'):
            prev_quote['terms_changed_message_id'] = mid
            prev_quote['fields'].pop('volume_lots', None)
            prev_quote['fields']['exercise_flag'] = clean_fields.get('exercise_flag')
        prev_quote['version'] += 1
        prev_quote['updated_message_id'] = mid
        if mid not in prev_quote['source_message_ids']:
            prev_quote['source_message_ids'].append(mid)
        for key in ('bid_price_yuan', 'ofr_price_yuan', 'market_prices', 'echo_of_message_id', 'reported_side'):
            if key not in clean_fields:
                prev_quote['fields'].pop(key, None)
        if clean_fields.get('market_prices') or before_q_snapshot.get('market_prices'):
            prev_quote['fields']['anchor_yield_pct'] = clean_fields.get('anchor_yield_pct')
        for k, v in clean_fields.items():
            if k in book_side_keys or v is not None:
                prev_quote['fields'][k] = v
        prev_quote['evidence_text'] = ev_text
        q_entity = prev_quote
        _record_amendment(
            state,
            amendment_results,
            target_type='quote',
            entity=q_entity,
            before_fields=before_q,
            after_fields=q_entity['fields'],
            attribution_level='L1_EXPLICIT_BOND',
            raw_tokens={},
            message_id=mid,
        )
        if 'MODIFY' not in intents and direction == 'received':
            intents.append('COUNTER_QUOTE')
    elif prev_quote is not None and grouped:
        q_entity = prev_quote
        q_entity['updated_message_id'] = mid
        q_entity['source_message_ids'].append(mid)
        q_entity['evidence_text'] = ev_text
        if 'NEW_QUOTE' not in intents:
            intents.append('NEW_QUOTE')
    else:
        qid = _alloc_id(state, 'quote', 'sq')
        q_entity = {
            'quote_id': qid,
            'version': 1,
            'status': 'active',
            'turn_seq_created': state.get('turn_seq', 0),
            'source_message_id': mid,
            'updated_message_id': mid,
            'source_message_ids': [mid],
            'sender_id': message.get('sender_id'),
            'message_direction': direction,
            'parent_fuzzy_inquiry_id': None,
            'fields': clean_fields,
            'evidence_text': ev_text,
        }
        if prev_quote is not None:
            prev_quote['status'] = 'superseded'
            prev_quote['superseded_by_quote_id'] = qid
        if independent_market:
            q_entity['independent_market'] = True
        state['quotes'].append(q_entity)
        if 'NEW_QUOTE' not in intents:
            intents.append('NEW_QUOTE')

    if not independent_market:
        q_entity.pop('independent_market', None)
    # R4: 若是对手方发来盘口，按 CODE/NAME 双键匹配已有活跃询价单并只更新与我方方向相对的一侧（K3）；
    # 若无该券活跃询价单，只进行情簿（K2），若有活跃模糊询盘且品种匹配则归入候选报价池。
    matched_concrete_inq = False
    if direction == 'received':
        live = [
            i for i in reversed(_active_inquiries(state))
            if not independent and not _is_focus_closed(state, i) and _inquiry_matches_bond(
                i, clean_fields.get('bond_code'), clean_fields.get('bond_name'), clean_fields.get('market')
            ) and not _ambiguous_name_in_message(message, i)
            and not _opposite_counter_proposal(i, q_dict)
            and (not i.get('counterparty_sender_id') or not message.get('sender_id')
                 or i['counterparty_sender_id'] == message['sender_id'])
        ]
        if grouped or len(live) > 1:
            q_side = clean_fields.get('quote_side')
            our_side = {'bid': 'ofr', 'ofr': 'bid'}.get(q_side)
            prices = (clean_fields.get('yield_pct'), clean_fields.get('net_price'), clean_fields.get('full_price'))
            amount = clean_fields.get('volume_wan')
            if multi_lot:
                live = [i for i in live if i.get('updated_message_id') != mid and _num_close(i['fields'].get('volume_wan'), amount)]
            linked = {prev_quote['quote_id']} if prev_quote and any(prev_quote['quote_id'] in i.get('related_quote_ids', []) for i in live) else set()
            chosen = _inquiry_lot(live, refs or linked, our_side, prices, amount)
            live = [chosen] if chosen else []
        for inq in live:
            if _inquiry_matches_bond(inq, clean_fields.get('bond_code'), clean_fields.get('bond_name')):
                matched_concrete_inq = True
                before_i = copy.deepcopy(inq['fields'])
                if not inq['fields'].get('bond_code') and clean_fields.get('bond_code'):
                    inq['fields']['bond_code'] = clean_fields['bond_code']
                    inq['fields']['market'] = clean_fields.get('market')
                if not inq['fields'].get('tenor_raw') and clean_fields.get('tenor_raw'):
                    inq['fields']['tenor_raw'] = clean_fields['tenor_raw']
                our_dir = inq['fields'].get('our_direction')
                q_side = clean_fields.get('quote_side')
                if q_side == 'bilateral' and inq['fields'].get('our_direction_source') == 'default_bid':
                    # 双边行情没有表明对方选择了哪侧，保留两个真实盘口，不转成协商价量。
                    our_dir = None
                if (q_side in ('bid', 'ofr') and (our_dir not in ('bid', 'ofr')
                        or inq['fields'].get('our_direction_source') == 'default_bid')
                        and not inq['fields'].get('filled_volume_wan')):
                    our_dir = 'bid' if q_side == 'ofr' else 'ofr'
                    inq['fields']['our_direction'] = our_dir
                    inq['fields']['our_direction_source'] = 'counter_quote'
                if our_dir in ('bid', 'ofr'):
                    opp_y_key = 'ofr_yield_pct' if our_dir == 'bid' else 'bid_yield_pct'
                    opp_v_key = 'ofr_volume_wan' if our_dir == 'bid' else 'bid_volume_wan'
                    cy = clean_fields.get(opp_y_key)
                    cv = clean_fields.get(opp_v_key)
                    price_leg = (clean_fields.get('market_prices') or {}).get('ofr' if our_dir == 'bid' else 'bid')
                else:
                    opp_y_key = opp_v_key = ''
                    cy = cv = price_leg = None
                if price_leg or before_q_snapshot.get('market_prices'):
                    inq['firm_counter_yield_pct'] = None
                    inq['fields']['counter_yield_pct'] = None
                    inq['fields']['counter_net_price'] = None
                    inq['fields']['counter_full_price'] = None
                    inq['fields']['counter_price_form'] = None
                    if price_leg:
                        pk = price_leg.get('kind')
                        inq['fields']['counter_price_form'] = {'N': '净价', 'F': '全价', 'Y': '收益率'}.get(pk)
                        if pk in ('N', 'F'):
                            inq['fields']['counter_net_price' if pk == 'N' else 'counter_full_price'] = price_leg.get(
                                'value'
                            )
                if q_side not in ('bid', 'ofr', 'bilateral'):
                    if cy is None:
                        cy = clean_fields.get('yield_pct')
                    if cv is None:
                        cv = clean_fields.get('volume_wan')
                if cy is not None:
                    inq['fields']['counter_yield_pct'] = cy
                    inq['firm_counter_yield_pct'] = cy
                elif prev_quote is not None and q_side in ('bid', 'ofr', 'bilateral') and before_q_snapshot.get(opp_y_key) is not None:
                    inq['fields']['counter_yield_pct'] = None
                if cv is not None:
                    inq['fields']['counter_volume_wan'] = cv
                    inq['last_vol_proposer'] = 'counter'
                elif prev_quote is not None and q_side in ('bid', 'ofr', 'bilateral') and before_q_snapshot.get(opp_v_key) is not None:
                    inq['fields']['counter_volume_wan'] = None
                if cy is not None or cv is not None:
                    inq.pop('source_withdrawn', None)
                    inq['last_proposer'] = 'counter'
                    inq.pop('has_pending_ask', None)
                if clean_fields.get('valuation_cnbd') is not None:
                    inq['fields']['anchor_yield_pct'] = clean_fields['valuation_cnbd']
                # 若首轮开单使用了无锚点2位简写（如 "32 bid"），收到对手方真实盘口/估值后自动复核整数位
                pending_tok = inq.get('pending_shorthand_token')
                auth_anchor = cy or clean_fields.get('bid_yield_pct') or clean_fields.get('valuation_cnbd')
                if pending_tok and auth_anchor is not None:
                    rechecked = resolve_shorthand_yield(pending_tok, auth_anchor, max_bp_diff=45.0)
                    if rechecked is not None:
                        inq['fields']['yield_pct'] = rechecked
                        inq['fields']['anchor_yield_pct'] = auth_anchor
                    inq.pop('pending_shorthand_token', None)
                if q_entity['quote_id'] not in inq['related_quote_ids']:
                    inq['related_quote_ids'].append(q_entity['quote_id'])
                # S9：留痕对手双边盘口（不写我方槽位，不改上面 K3 的对手价量）
                _stamp_counter_market(inq, q_entity, state)
                _enrich_inquiry_bid_ofr_highlight(inq)
                _set_focus(state, inq['inquiry_id'])
                biz_inq_changed = any(
                    inq['fields'].get(k) != before_i.get(k)
                    for k in ('bond_code', 'bond_name', 'counter_yield_pct', 'counter_volume_wan', 'counter_net_price', 'counter_full_price')
                )
                our_has_explicit_dir = bool(
                    inq['fields'].get('our_direction') in ('bid', 'ofr')
                    and (
                        inq['fields'].get('yield_pct') is not None
                        or inq['fields'].get('volume_wan') is not None
                        or inq.get('created_by_our')
                    )
                )
                if biz_inq_changed or (our_has_explicit_dir and (cy is not None or cv is not None)):
                    # 原询价在短句议价后可能没有报价号。单券明示改盘同样使原消息失去承价资格。
                    if any(before_i.get(k) is not None and before_i.get(k) != inq['fields'].get(k)
                           for k in ('counter_yield_pct', 'counter_net_price', 'counter_full_price',
                                     'counter_price_form', 'counter_volume_wan')):
                        inq['terms_changed_message_id'] = mid
                    inq['version'] += 1
                    if inq.get('status') == 'inquiring':
                        inq['status'] = 'negotiating'
                    inq['updated_message_id'] = mid
                    inq['updated_turn_seq'] = state.get('turn_seq', 0)
                    inq['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time')) or inq.get('updated_epoch_hours')
                    if market_reply_to:
                        inq['market_reply'] = dict(request=market_reply_to, mid=mid, version=inq['version'], quote_id=q_entity['quote_id'],
                                                   quote_version=q_entity['version'])
                    else:
                        inq.pop('market_reply', None)
                    if mid not in inq['source_message_ids']:
                        inq['source_message_ids'].append(mid)
                    if target_inquiry_ids is not None and inq['inquiry_id'] not in target_inquiry_ids:
                        target_inquiry_ids.append(inq['inquiry_id'])
                    current_items.append(copy.deepcopy(inq))
                    _link_message_entity(state, mid, inq['inquiry_id'])
                    if 'COUNTER_QUOTE' not in intents:
                        intents.append('COUNTER_QUOTE')
                elif (target_inquiry_ids is not None and inq['inquiry_id'] not in target_inquiry_ids
                      and q_side in ('bid', 'ofr') and cy is not None and cv is not None):
                    # 同价量重报仍归属原询价，不重复升版。
                    target_inquiry_ids.append(inq['inquiry_id'])
                    _link_message_entity(state, mid, inq['inquiry_id'])
                break

        if not matched_concrete_inq:
            active_sfi = _get_active_fuzzy_inquiry(state)
            if active_sfi is not None and _fuzzy_category_matches(active_sfi['fields'].get('category'), clean_fields):
                fid = active_sfi['fuzzy_inquiry_id']
                q_entity['parent_fuzzy_inquiry_id'] = fid
                q_entity['fields']['parent_fuzzy_inquiry_id'] = fid
                if q_entity['quote_id'] not in active_sfi['candidate_quote_ids']:
                    active_sfi['candidate_quote_ids'].append(q_entity['quote_id'])
                if active_sfi.get('status') == 'open':
                    active_sfi['status'] = 'quoted'
                active_sfi['updated_message_id'] = mid
                if mid not in active_sfi['source_message_ids']:
                    active_sfi['source_message_ids'].append(mid)
                if target_fuzzy_inquiry_ids is not None and fid not in target_fuzzy_inquiry_ids:
                    target_fuzzy_inquiry_ids.append(fid)
                _link_message_entity(state, mid, fid)
    # 历史消息的量推断不能沿用到本轮。
    q_entity.pop('market_volume_only_side', None)
    if prev_quote is not None:
        q_entity['updated_turn_seq'] = state['turn_seq']
    q_entity['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time'))
    quote_results.append(copy.deepcopy(q_entity))
    current_items.append(copy.deepcopy(q_entity))
    state['focus_quote_id'] = q_entity['quote_id']
    if not matched_concrete_inq:
        state['focus_quote_turn'] = state.get('turn_seq', 0)
    _link_message_entity(state, mid, q_entity['quote_id'])

    inquiry_fields = _quote_fields_for_inquiry(q_entity)
    replace_price_form = bool(clean_fields.get('market_prices') or before_q_snapshot.get('market_prices')) or any(
        fields.get(key) is not None
        for fields in (clean_fields, before_q_snapshot)
        for key in ('net_price', 'full_price', 'bid_price_yuan', 'ofr_price_yuan')
    )
    _upsert_bond_anchor(
        state,
        bond_code=clean_fields.get('bond_code'),
        market=clean_fields.get('market'),
        bond_name=clean_fields.get('bond_name'),
        tenor_raw=clean_fields.get('tenor_raw'),
        exercise_flag=clean_fields.get('exercise_flag'),
        quote_side=clean_fields.get('quote_side'),
        bid_yield_pct=clean_fields.get('bid_yield_pct'),
        ofr_yield_pct=clean_fields.get('ofr_yield_pct'),
        valuation_cnbd=clean_fields.get('valuation_cnbd'),
        last_yield_pct=clean_fields.get('yield_pct'),
        bid_volume_wan=inquiry_fields.get('bid_volume_wan'),
        ofr_volume_wan=inquiry_fields.get('ofr_volume_wan'),
        net_price=clean_fields.get('net_price'),
        full_price=clean_fields.get('full_price'),
        replace_price_form=replace_price_form,
        book_source=direction,
        quote_id=q_entity['quote_id'],
        message_id=mid,
    )
    return q_entity


def _disambiguate_anchors_by_price(
    cand_anchors: list[dict],
    raw_decimal_yields: list[float],
    raw_digit_tokens: list[str],
    *,
    margin_bp: float = 1.5,
) -> tuple[dict | None, str | None]:
    """在候选债券锚点子集内基于完整小数收益率或 2~4 位尾数简写做价格锚点唯一消歧。"""
    if len(cand_anchors) <= 1:
        return (cand_anchors[0], None) if cand_anchors else (None, None)
    if raw_decimal_yields:
        y0 = raw_decimal_yields[0]
        scored = []
        for anc in sorted(cand_anchors, key=lambda x: -x.get('turn_seq', 0)):
            refs = [
                r for r in (
                    anc.get('ofr_yield_pct'),
                    anc.get('bid_yield_pct'),
                    anc.get('last_yield_pct'),
                    anc.get('valuation_cnbd'),
                )
                if r is not None
            ]
            if not refs:
                continue
            diff_bp = min(abs(y0 - r) * 100.0 for r in refs)
            if diff_bp <= 22.0:
                scored.append((diff_bp, -anc.get('turn_seq', 0), anc))
        scored.sort(key=lambda x: (x[0], x[1]))
        if len(scored) == 1 or (len(scored) > 1 and scored[0][0] + margin_bp < scored[1][0]):
            best_anc = scored[0][2]
            return best_anc, f"收益率 {y0}% 消歧匹配 {best_anc.get('bond_name')}（相差 {scored[0][0]:.1f}bp）"
    if raw_digit_tokens:
        tok0 = raw_digit_tokens[0]
        shorthand_matches = []
        for anc in sorted(cand_anchors, key=lambda x: -x.get('turn_seq', 0)):
            best_diff = None
            for cand_ref in (
                anc.get('ofr_yield_pct'),
                anc.get('bid_yield_pct'),
                anc.get('last_yield_pct'),
                anc.get('valuation_cnbd'),
            ):
                if cand_ref is None:
                    continue
                resolved = resolve_shorthand_yield(tok0, cand_ref, max_bp_diff=18.0)
                if resolved is not None:
                    diff_bp = abs(resolved - cand_ref) * 100.0
                    if best_diff is None or diff_bp < best_diff:
                        best_diff = diff_bp
            if best_diff is not None:
                shorthand_matches.append((best_diff, -anc.get('turn_seq', 0), anc))
        shorthand_matches.sort(key=lambda x: (x[0], x[1]))
        if len(shorthand_matches) == 1 or (
            len(shorthand_matches) > 1 and shorthand_matches[0][0] + margin_bp < shorthand_matches[1][0]
        ):
            best_anc = shorthand_matches[0][2]
            return best_anc, f"非标尾数 '{tok0}' 消歧匹配 {best_anc.get('bond_name')}"
    return None, None


def _resolve_target_context(
    state: dict,
    message: dict,
    line: str,
    explicit_anchors: list[dict],
    raw_decimal_yields: list[float],
    raw_digit_tokens: list[str],
    reference: dict | None = None,
    cand_out: list[str] | None = None,
    volume_reply: bool = False,
    has_price_expr: bool = False,
) -> tuple[dict | None, dict | None, str, str]:
    """执行 L1~L5 上下文归属阶梯，返回 (target_inquiry, target_anchor, level, reason)。"""
    active_inqs = [inq for inq in _active_inquiries(state) if not _is_focus_closed(state, inq)]
    anchors = [a for a in state.get('bond_anchors', {}).values() if not a.get('historical_identity')]

    def _add_cand(inq_obj: dict | None) -> None:
        if cand_out is not None and inq_obj and inq_obj.get('inquiry_id') not in cand_out:
            cand_out.append(inq_obj['inquiry_id'])

    bound_id = (reference or {}).get('confirmed_inquiry_id')
    if bound_id and not explicit_anchors:
        order = next((i for i in active_inqs if i['inquiry_id'] == bound_id), None)
        if order is None:
            return None, None, 'UNRESOLVED', '待确认的询价已经失效'
        _add_cand(order)
        anchor = state['bond_anchors'].get(_field_anchor_key(state, order['fields']))
        return order, anchor, 'L4_PRICE_ANCHOR', '沿用本次确认对应的唯一在谈询价'

    def find_inq_for_anchor(anc: dict | None) -> dict | None:
        if not anc:
            return None
        for inq in reversed(active_inqs):
            if _matches_anchor(inq, anc):
                return inq
        return None

    rr = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
    ref_mid = message.get('reply_to_message_id') or rr.get('message_id')
    if reference is not None and reference.get('ref_message_id'):
        ref_mid = reference['ref_message_id']
    explicit_qid = message.get('target_quote_id') or (reference or {}).get('resolved_offer_id')
    linked_ids = []
    if explicit_qid:
        linked_ids.append(explicit_qid)
    elif ref_mid and ref_mid in state.get('message_quote_links', {}):
        linked_ids.extend(state['message_quote_links'][ref_mid])
    elif reference is not None and reference.get('linked_ids'):
        linked_ids.extend(reference['linked_ids'])

    linked_by_bkey: dict[str, tuple[dict | None, dict | None, str]] = {}
    is_pure_supplement_or_cancel = bool(
        not raw_decimal_yields
        and not raw_digit_tokens
        and not re.search(r'(\d+(?:\.\d+)?)\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|(?<![0-9.])([1-9]\d*00)(?![0-9.%])', line, re.I)
    )
    if linked_ids:
        for lid in linked_ids:
            for inq in reversed(state['inquiries']):
                if inq.get('status') in ('cancelled', 'expired'):
                    continue
                if inq.get('status') == 'filled' and not is_pure_supplement_or_cancel:
                    continue
                if _lot_is_referenced(inq, {lid}):
                    bkey = _bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name'))
                    anc_k = _field_anchor_key(state, inq['fields'])
                    anc = state['bond_anchors'].get(anc_k) if anc_k else None
                    # 根因：成交后询价被 _is_focus_closed 排除出活跃集。引用若把目标询价丢成 None，
                    # 后面的 DEAL_LOCKED / 改成交都不会执行，尾数价格会另开询价或空过门闩。
                    linked_by_bkey[bkey] = (inq, anc, lid)
            for q in reversed(state['quotes']):
                if q['quote_id'] == lid and q.get('status') == 'active':
                    bkey = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
                    anc_k = _field_anchor_key(state, q['fields'])
                    anc = state['bond_anchors'].get(anc_k) if anc_k else None
                    anc = _lot_anchor(anc, q) if anc else None
                    inq_for_q = next((i for i in reversed(state['inquiries']) if i.get('status') not in ('cancelled', 'expired') and _lot_is_referenced(i, {lid})), None)
                    if bkey not in linked_by_bkey or linked_by_bkey[bkey][2] == lid:
                        linked_by_bkey[bkey] = (inq_for_q, anc, lid)
            for d in reversed(state.get('deals', [])):
                if d.get('deal_id') == lid or (d.get('inquiry_id') and d.get('inquiry_id') == lid):
                    df = d.get('fields') or {}
                    d_code, d_name = df.get('bond_code'), df.get('bond_name')
                    if not (d_code or d_name):
                        continue
                    bkey = _bond_key(d_code, d_name)
                    anc_k = _find_anchor_key(state, d_code, d_name)
                    anc = state['bond_anchors'].get(anc_k) if anc_k else None
                    if anc is None:
                        anc = {
                            'bond_key': bkey,
                            'bond_code': d_code,
                            'market': df.get('market') or infer_market(d_code or ''),
                            'bond_name': d_name,
                            'last_yield_pct': df.get('yield_pct'),
                            'net_price': df.get('net_price'),
                            'full_price': df.get('full_price'),
                            'aliases': _build_bond_aliases(d_name, d_code, df.get('market')),
                        }
                    # 回复「成交」时链接的是 deal_id。find_inq_for_anchor 只看未结案询价，
                    # 带价格的后续句会被当成没有目标。必须按成交单上的 inquiry_id 把原询价带回来。
                    inq_for_d = _inquiry_by_id(state, d.get('inquiry_id')) or find_inq_for_anchor(anc)
                    if bkey not in linked_by_bkey or (linked_by_bkey[bkey][0] is None and inq_for_d is not None):
                        linked_by_bkey[bkey] = (inq_for_d, anc, lid)
            rctx_obj = reference.get('context') if (isinstance(reference, dict) and isinstance(reference.get('context'), dict)) else None
            if rctx_obj:
                for rc_d in (rctx_obj.get('deals') or []):
                    if not isinstance(rc_d, dict):
                        continue
                    if lid in (rc_d.get('deal_id'), rc_d.get('inquiry_id')):
                        rc_f = rc_d.get('fields') if isinstance(rc_d.get('fields'), dict) else rc_d
                        d_code, d_name = rc_f.get('bond_code'), rc_f.get('bond_name')
                        if not (d_code or d_name):
                            continue
                        bkey = _bond_key(d_code, d_name)
                        if bkey in linked_by_bkey:
                            continue
                        anc_k = _find_anchor_key(state, d_code, d_name)
                        anc = state['bond_anchors'].get(anc_k) if anc_k else {
                            'bond_key': bkey,
                            'bond_code': d_code,
                            'market': rc_f.get('market') or infer_market(d_code or ''),
                            'bond_name': d_name,
                            'last_yield_pct': rc_f.get('yield_pct'),
                            'aliases': _build_bond_aliases(d_name, d_code, rc_f.get('market')),
                        }
                        linked_by_bkey[bkey] = (
                            _inquiry_by_id(state, rc_d.get('inquiry_id')) or find_inq_for_anchor(anc),
                            anc,
                            lid,
                        )

    if explicit_qid and not linked_by_bkey:
        return None, None, 'UNRESOLVED', '指定报价已失效或不在本会话，不切换到其他档'

    # L2 兜底：被引消息不在 message_quote_links（如会话压缩、历史窗口外、采集端只给快照）时，用被引原文里的已知债券定位
    if not linked_by_bkey and not explicit_qid and reference is not None and reference.get('text'):
        ref_text = norm_spot_text(reference['text'])
        ref_ancs, _ = _match_explicit_bonds_in_text(state, ref_text)
        seen_ref_keys = {a['bond_key'] for a in ref_ancs}
        for ln in ref_text.splitlines():
            r_code, _, r_name, _ = _extract_new_bond_from_line(ln)
            if r_code or r_name:
                rk = _find_anchor_key(state, r_code, r_name)
                if rk and rk not in seen_ref_keys:
                    seen_ref_keys.add(rk)
                    ref_ancs.append(state['bond_anchors'][rk])
        for anc in ref_ancs:
            inq_for_a = find_inq_for_anchor(anc)
            linked_by_bkey[anc['bond_key']] = (inq_for_a, anc, f"snapshot:{ref_mid or ''}")

    # L1: 句中显式出现债券代码/简称/别名
    if explicit_anchors:
        cands = list(explicit_anchors)
        if len(cands) > 1 and linked_by_bkey:
            scoped = [a for a in cands if a.get('bond_key') in linked_by_bkey]
            if scoped:
                cands = scoped
        if len(cands) > 1:
            disamb_anc, disamb_rsn = _disambiguate_anchors_by_price(cands, raw_decimal_yields, raw_digit_tokens)
            if disamb_anc is not None:
                inq = find_inq_for_anchor(disamb_anc)
                return inq, disamb_anc, 'L1_EXPLICIT_BOND', f"显式提及债券并价格消歧：{disamb_rsn}"
            active_cands = [a for a in cands if find_inq_for_anchor(a) is not None]
            if len(active_cands) == 1:
                anc = active_cands[0]
            else:
                for ca in (active_cands or cands):
                    _add_cand(find_inq_for_anchor(ca))
                return None, None, 'UNRESOLVED', f"显式提及 {len(cands)} 只候选债券且无法唯一消歧"
        else:
            anc = cands[0]
        if anc.get('bond_key') in linked_by_bkey:
            linked_inq, linked_anc, lid = linked_by_bkey[anc['bond_key']]
            return linked_inq, linked_anc, 'L2_REPLY_REFERENCE', f'引用同券指定档 {lid}'
        inq = find_inq_for_anchor(anc)
        return inq, anc, 'L1_EXPLICIT_BOND', f"显式提及债券 {anc.get('bond_code') or ''} {anc.get('bond_name') or ''}".strip()

    # L2: 引用回复消息 ID 或显式指定 target_quote_id
    if linked_by_bkey:
        if len(linked_by_bkey) == 1:
            inq, anc, lid = next(iter(linked_by_bkey.values()))
            label = '引用关联ID' if inq is not None else '引用关联报价ID'
            return inq, anc, 'L2_REPLY_REFERENCE', f'{label} {lid}'
        cand_anchors = [anc for (_, anc, _) in linked_by_bkey.values() if anc is not None]
        sub_matched, _ = _match_anchors_subset_in_text(cand_anchors, line)
        if len(sub_matched) == 1:
            best_anc = sub_matched[0]
            inq, _, lid = linked_by_bkey[best_anc['bond_key']]
            return inq or find_inq_for_anchor(best_anc), best_anc, 'L2_REPLY_REFERENCE', f"引用批量消息并按简称命中 {best_anc.get('bond_name')} ({lid})"
        if len(sub_matched) > 1:
            cand_anchors = sub_matched
        best_anc, disamb_rsn = _disambiguate_anchors_by_price(cand_anchors, raw_decimal_yields, raw_digit_tokens)
        if best_anc is not None and best_anc.get('bond_key') in linked_by_bkey:
            inq, _, lid = linked_by_bkey[best_anc['bond_key']]
            return inq or find_inq_for_anchor(best_anc), best_anc, 'L2_REPLY_REFERENCE', f"引用批量消息价格消歧（{disamb_rsn}, {lid}）"
        return None, None, 'UNRESOLVED', f"引用批量消息 {ref_mid or explicit_qid} 关联 {len(linked_by_bkey)} 只债券且无法唯一消歧"

    directed = _supplemented_offer_for_action(state, message, line)
    if directed:
        anchor = state['bond_anchors'].get(_field_anchor_key(state, directed['fields']))
        if anchor:
            inq = next((i for i in active_inqs if directed['quote_id'] in i.get('related_quote_ids', ())), None)
            return inq, _lot_anchor(anchor, directed), 'L3_UNIQUE_ACTIVE', '当前方向只有一笔明确补过方向的有效单边盘'

    # 对手分两句先点券、再报条件。只在紧邻的一对一会话中选择已有询价，价格相似不能抢走标的。
    recent = state.get('seen_message_ids') or []
    if (len(recent) >= 2 and (raw_decimal_yields or raw_digit_tokens or volume_reply)
            and not (ref_mid or explicit_qid or (reference or {}).get('has_reference'))):
        previous = state['sources'].get(recent[-2]) or {}
        selected = previous.get('designated_bond')
        if selected:
            if message.get('conversation_type') == 'group' or not _same_recent_dialog(previous, message, allow_undated=True):
                return None, None, 'UNRESOLVED', '上句指定的债券已失效，请重新指定标的'
            matches = [
                i for i in active_inqs if _matches_anchor(i, selected) and _inquiry_on_message_day(state, i, message)
                and not _bond_identity_conflict(i['fields'].get('bond_name'), selected.get('bond_name'))
                and (not i.get('counterparty_sender_id') or i['counterparty_sender_id'] == previous.get('sender_id'))
            ]
            if len(matches) != 1:
                return None, None, 'UNRESOLVED', '上句指定的债券没有唯一在谈询价'
            inq = matches[0]
            _add_cand(inq)
            anchor = state['bond_anchors'].get(_field_anchor_key(state, inq['fields']))
            return inq, anchor, 'L5_TEMPORAL_FOCUS', '对手上句指定在谈债券'

    # 独立发言紧随转发时可以指代该券。显式标的、引用和更新过的交易始终优先。
    focus = state.get('focus_bond_info') or {}
    info_turn = int(focus.get('turn_seq') or 0)
    if (info_turn and not ref_mid and not explicit_qid and not (reference or {}).get('has_reference')
            and info_turn > max(int(state.get('focus_quote_turn') or 0),
                                int(state.get('last_closed_turn_seq') or 0),
                                max((int(i.get('updated_turn_seq') or 0) for i in active_inqs), default=0))):
        identity = _sent_bond_anchor(state, message)
        if identity:
            matches = [i for i in active_inqs if _matches_anchor(i, identity)]
            if len(matches) <= 1:
                return (matches[0] if matches else None), identity, 'L5_TEMPORAL_FOCUS', '最近本方指定的债券'
            return None, None, 'UNRESOLVED', '同券有多笔询价，无法唯一确定'
        if len(focus.get('bonds') or []) > 1:
            return None, None, 'UNRESOLVED', '本方同时提及多只债券，请指定标的'
        source = state['sources'].get(focus.get('message_id')) or {}
        if source.get('bond_info_only') and not _same_recent_dialog(source, message):
            return None, None, 'UNRESOLVED', '先前的券信息已失效，请明确指定标的'

    has_explicit_modify_kw = bool(re.search(r'改价|改成|改为|改到|调整|换成', line))

    # L4 价格锚点辅助多券消歧：偏差 >22bp 绝不触发 needs_clarification；
    # 若为无对应在谈券的跨券挂单延续（如 "2.02继续bid"），静默忽略且保持 processing_status='ok'
    anchors_with_price = [a for a in anchors if _anchor_reference_yield(a) is not None]
    has_unpriced_anchor = any(_anchor_reference_yield(a) is None for a in anchors)
    if raw_decimal_yields and anchors_with_price and not has_unpriced_anchor and not has_explicit_modify_kw:
        y0 = raw_decimal_yields[0]
        scored = []
        for anc in sorted(anchors_with_price, key=lambda x: -x.get('turn_seq', 0)):
            ref_y = _anchor_reference_yield(anc)
            if ref_y is not None:
                diff_bp = abs(y0 - ref_y) * 100.0
                if diff_bp <= 22.0:
                    scored.append((diff_bp, -anc.get('turn_seq', 0), anc))
        if len(scored) == 1 or (len(scored) > 1 and scored[0][0] + 3.0 < scored[1][0]):
            best_anc = scored[0][2]
            inq = find_inq_for_anchor(best_anc)
            if len(active_inqs) == 1 and inq == active_inqs[0]:
                return inq, best_anc, 'L3_UNIQUE_ACTIVE', f"唯一活跃询价 {inq['inquiry_id']}（价格锚点相差 {scored[0][0]:.1f}bp）"
            return inq, best_anc, 'L4_PRICE_ANCHOR', f"收益率 {y0}% 匹配 {best_anc.get('bond_name')} 锚点（相差 {scored[0][0]:.1f}bp）"
        if not scored and '继续' in line:
            return None, None, 'UNRESOLVED', f'价格 {y0}% 在当前上下文无对应债券锚点，静默忽略（不触发澄清）'

    # L4 针对 2/3/4 位非规范尾数在多券场景下的锚点消歧（如多券并存时说 "985"、"015"、"2575"、"23来5k"）
    if raw_digit_tokens and len(anchors) > 1:
        tok0 = raw_digit_tokens[0]
        shorthand_matches = []
        for anc in sorted(anchors, key=lambda x: -x.get('turn_seq', 0)):
            for cand_ref in (anc.get('ofr_yield_pct'), anc.get('bid_yield_pct'), anc.get('last_yield_pct'), anc.get('valuation_cnbd')):
                if cand_ref is None:
                    continue
                resolved = resolve_shorthand_yield(tok0, cand_ref, max_bp_diff=18.0)
                if resolved is not None:
                    diff_bp = abs(resolved - cand_ref) * 100.0
                    shorthand_matches.append((diff_bp, -anc.get('turn_seq', 0), anc))
                    break
        if len(shorthand_matches) == 1:
            best_anc = shorthand_matches[0][2]
            return find_inq_for_anchor(best_anc), best_anc, 'L4_PRICE_ANCHOR', f"非标数字 '{tok0}' 唯一匹配 {best_anc.get('bond_name')} 价格锚点"
        if shorthand_matches:
            shorthand_matches.sort(key=lambda x: (x[0], x[1]))
            if shorthand_matches[0][0] + 2.5 < shorthand_matches[1][0]:
                best_anc = shorthand_matches[0][2]
                return find_inq_for_anchor(best_anc), best_anc, 'L4_PRICE_ANCHOR', f"非标数字 '{tok0}' 最优匹配 {best_anc.get('bond_name')} 价格锚点"

    # 连续私聊中，已明确回价的对手紧接着补量、再带价问是否点券，优先于另一只的待问单。
    if (not raw_decimal_yields and not raw_digit_tokens and not (ref_mid or explicit_qid)
            and not (reference or {}).get('has_reference') and message.get('conversation_type') != 'group'):
        paired = _linked_price_reply(state, message, line, active_inqs, volume_reply)
        if paired is not None:
            _add_cand(paired)
            anchor = state['bond_anchors'].get(_field_anchor_key(state, paired['fields']))
            return paired, anchor, 'L5_TEMPORAL_FOCUS', '承接同一对手刚报的价格和数量'

    # R8: 无券名无价格的拍板/确认/条件句优先回到存在 has_pending_ask 的未结案询价（如 R9–R12 回到 24镇城03）
    if not raw_decimal_yields and not raw_digit_tokens and not has_price_expr:
        pending_ask_inqs = [i for i in active_inqs if i.get('has_pending_ask')]
        if len(pending_ask_inqs) == 1:
            pinq = pending_ask_inqs[0]
            top_id = _pop_to_live(state)
            top_inq = next((i for i in active_inqs if i['inquiry_id'] == top_id), None) if top_id else None
            skip_r8_for_newer_counter = bool(
                top_inq is not None and top_inq is not pinq
                and int(top_inq.get('updated_turn_seq') or 0) > int(pinq.get('updated_turn_seq') or 0)
                and top_inq.get('last_proposer') == 'counter'
                and any(top_inq['fields'].get(k) is not None for k in (
                    'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan'
                ))
                and pinq.get('last_proposer') == 'our'
            )
            if not skip_r8_for_newer_counter:
                # 对手紧接本方新挂询价只报量，优先答复刚发出的这笔，不回切到更早的等待询价。
                if volume_reply and message.get('message_direction') == 'received' and not ref_mid:
                    fresh = next((i for i in active_inqs if i['inquiry_id'] == state.get('focus_inquiry_id')), None)
                    mids = state.get('seen_message_ids') or []
                    if (fresh and fresh is not pinq and len(mids) >= 2 and fresh.get('created_message_id') == mids[-2]
                            and fresh.get('last_proposer') == 'our' and not _detect_direction(line, 'received')[0]
                            and all(fresh['fields'].get(k) is None for k in (
                                'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan'
                            ))):
                        pinq = fresh
                _add_cand(pinq)
                anc_k = _field_anchor_key(state, pinq['fields'])
                return pinq, state['bond_anchors'].get(anc_k) if anc_k else None, 'L5_TEMPORAL_FOCUS', f"回切待问询答复询价 {pinq['inquiry_id']}"

    # R3: 焦点行情交接——当刚贴出新券纯行情（focus_quote_turn 晚于所有活跃询价最近更新轮次）且该券尚无活跃询价时，
    # 后续无券名短句指向该新行情锚点，防止被旧唯一活跃询价 L3 抢走（R29/R63/R65/R136/R199）
    fq_id = state.get('focus_quote_id')
    fq_turn = int(state.get('focus_quote_turn') or 0)
    if fq_id and fq_turn > 0:
        max_inq_turn = max((int(i.get('updated_turn_seq') or 0) for i in active_inqs), default=0)
        if fq_turn > max_inq_turn:
            fq = next((q for q in reversed(state.get('quotes', [])) if q['quote_id'] == fq_id and q.get('status') != 'cancelled'), None)
            if fq is not None:
                anc_k = _field_anchor_key(state, fq['fields'])
                fq_anc = state['bond_anchors'].get(anc_k) if anc_k else None
                if fq_anc is not None and find_inq_for_anchor(fq_anc) is None:
                    return None, fq_anc, 'L5_TEMPORAL_FOCUS', f"继承最新贴出行情 {fq_id}"

    # L3: 唯一活跃询价或唯一已知债券
    if len(active_inqs) == 1:
        inq = active_inqs[0]
        _add_cand(inq)
        anc_k = _field_anchor_key(state, inq['fields'])
        return inq, state['bond_anchors'].get(anc_k) if anc_k else None, 'L3_UNIQUE_ACTIVE', f"会话唯一活跃询价 {inq['inquiry_id']}"
    # 只有转发身份的券须先通过上方参与人、时序和中断检查，不从唯一标的兜底再次命中。
    if not active_inqs and len(anchors) == 1 and not anchors[0].get('info_source_id'):
        return None, anchors[0], 'L3_UNIQUE_ACTIVE', f"会话唯一已知债券行情 {anchors[0].get('bond_name') or anchors[0].get('bond_code')}"

    # L5: 时序焦点栈继承（_pop_to_live 自动跳过已成交/已撤/已锁定询价，退栈回到上一只未结案询价）
    for cand_i in reversed(active_inqs):
        _add_cand(cand_i)
    focus_inq_id = _pop_to_live(state)
    if focus_inq_id:
        for inq in reversed(state['inquiries']):
            if inq['inquiry_id'] == focus_inq_id and not _is_focus_closed(state, inq):
                anc_k = _field_anchor_key(state, inq['fields'])
                return inq, state['bond_anchors'].get(anc_k) if anc_k else None, 'L5_TEMPORAL_FOCUS', f'继承最近焦点询价 {focus_inq_id}'
    focus_qid = state.get('focus_quote_id')
    if focus_qid:
        for q in reversed(state['quotes']):
            if q['quote_id'] == focus_qid and q.get('status') == 'active':
                anc_k = _field_anchor_key(state, q['fields'])
                anc = state['bond_anchors'].get(anc_k) if anc_k else None
                return (find_inq_for_anchor(anc) if anc else None), anc, 'L5_TEMPORAL_FOCUS', f'继承最近焦点报价 {focus_qid}'

    return None, None, 'UNRESOLVED', '缺少可归属的债券上下文'


def _invalid_acceptance_size(text: str, amount: float | None) -> bool:
    """在扣除券名、期限、清算等要素后校验确认量。错量不得退化为接受全量。"""
    if amount is not None and amount <= 0:
        return True
    if amount is None and (done := ORAL_DONE_RE.fullmatch(_strip_confirm_decor(text))) and (done[1] or done[2]):
        return True
    if re.search(rf'(?:[-−－—–负~～]|{_REF_SIZE}\s*(?:至|到|或(?:者)?|/))\s*{_REF_SIZE}', text, re.I):
        return True
    return amount is None and bool(re.search(r'(?<![\d.])0(?:\d*|\.0+)(?![\d.])', text))


def _renewed_counter_price(state, message, line, inquiry, previous_quote_id=...):
    """同一对手刚发完唯一正式回单，又明确给出同券追加量。只沿用已双重核实的同侧收益率。"""
    f = inquiry['fields']
    ids = state.get('seen_message_ids') or []
    if (len(ids) < 2 or message.get('message_direction') != 'received'
            or message.get('conversation_type') == 'group' or not f.get('counter_volume_wan')
            or any(f.get('counter_' + k) is not None for k in _OFFER_PRICE_KEYS)
            or not re.fullmatch(r'(?:还有|另有|追加|再(?:出|给)|继续出)\s*\d+(?:\.\d+)?\s*(?:万|亿|kw?|w|e)?[了哈呀~～。!！\s]*', line, re.I)):
        return
    prior = (state.get('sources') or {}).get(ids[-2]) or {}
    stamp, previous = (_message_epoch_hours(x.get('message_time')) for x in (message, prior))
    if (not message.get('sender_id') or prior.get('sender_id') != message['sender_id']
            or prior.get('message_direction') != 'received' or prior.get('withdrawn')
            or _business_date(prior) != _business_date(message) or stamp is None or previous is None
            or not 0 <= (stamp - previous) * 3600 <= 300):
        return
    deals = [d for d in _live_deals(state) if d.get('status') == 'confirmed' and _deal_chain(d)
             and _deal_chain(d)[-1].get('message_id') == ids[-2]]
    if len(deals) != 1:
        return
    d = deals[0]
    df = d['fields']
    # 上笔回单和原盘口仅用于交叉核对。新询价保留本句新增量，不继承旧档编号或盘口量。
    if previous_quote_id is ...:
        # 兼容旧版四参调用。仅允许已有的明确同侧快照与回单交叉核对。工作流总是显式传入原档号。
        side = f.get('counter_market_quote_side')
        price = f.get('counter_market_'+side+'_yield_pct') if side in ('bid','ofr') else None
    else:
        parent = _inquiry_by_id(state, d.get('inquiry_id'))
        if not previous_quote_id or not parent or previous_quote_id not in (parent.get('related_quote_ids') or ()):
            return
        quotes = [q for q in state.get('quotes') or () if q.get('quote_id') == previous_quote_id
                  and q.get('message_direction')=='received' and q.get('status') not in ('cancelled','withdrawn')]
        if len(quotes)!=1 or not _deal_bond_same(df,quotes[0]['fields']):
            return
        market = quotes[0]['fields']
        side = market.get('quote_side')
        price = market.get(side+'_yield_pct') if side in ('bid','ofr') else None
    our = {'bid': 'ofr', 'ofr': 'bid'}.get(side)
    if (not our or our != df.get('our_direction') or f.get('our_direction') not in (None, our)
            or not _deal_bond_same(f, df) or not _deal_on_message_day(state, d, message)
            or not _num_close(df.get('yield_pct'), price)
            or df.get('yield_pct') is None):
        return
    f.update(our_direction=our, our_direction_source='counter_quote', counter_price_form='收益率',
             counter_yield_pct=df['yield_pct'], counter_price_source_deal_id=d['deal_id'])
    inquiry['firm_counter_yield_pct'] = df['yield_pct']


def _tranche_offer(state: dict, amount: float | None, line: str) -> dict | None:
    """对手明确先成交一部分，本方紧接着独立报出另一数量。沿用券，不回写原成交。"""
    mids = state.get('seen_message_ids') or []
    if (not amount or amount <= 0 or len(mids) < 2 or CONFIRM_NEGATION_GUARD_RE.search(line)
            or not re.search(r'可以\s*\d|\d\s*可以', line)):
        return None
    prior = (state.get('sources') or {}).get(mids[-2]) or {}
    if prior.get('message_direction') != 'received':
        return None
    core = _strip_confirm_decor(norm_spot_text(prior.get('raw_text') or ''))
    if '先' not in core or not ORAL_DONE_RE.fullmatch(core):
        return None
    linked = (state.get('message_quote_links') or {}).get(mids[-2]) or []
    recent = [d for d in _live_deals(state) if d.get('deal_id') in linked]
    if (len(recent) != 1 or _num_close(amount, recent[0]['fields'].get('volume_wan'))
            or prior.get('has_reference')):
        return None
    selected = _inquiry_by_id(state, recent[0].get('inquiry_id'))
    if not selected:
        return None
    # 上轮对别的未结询价有明确报价或选择时，不能抢占其焦点。
    others = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
    if len(others) == 1 or any(i.get('updated_turn_seq', 0) >= selected.get('updated_turn_seq', 0) for i in others):
        return None
    return recent[0]


def _indistinguishable_offer(state: dict, selected: dict, *, is_sent: bool) -> bool:
    """无引用的成交确认不能只靠消息先后区分两笔完全相同的有效提议。"""
    keys = ('counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan') if is_sent else (
        'yield_pct', 'net_price', 'full_price', 'volume_wan',
    )
    f = selected['fields']
    if not any(f.get(k) is not None for k in keys[:-1]) or not f.get(keys[-1]):
        return False
    return any(
        i is not selected and not _is_focus_closed(state, i)
        and i.get('status') == selected.get('status')
        and i.get('last_proposer') == selected.get('last_proposer')
        and all(i['fields'].get(k) == f.get(k) for k in ('our_direction', *keys))
        for i in _active_inquiries(state)
    )


def _record_priced_deal(state, message, report, reference, quote, deals, items, targets, issues):
    """保留明示成交价。仅唯一未结询价具备方向和数量时才产生带编号的口头成交。"""
    mid = message['message_id']
    refs = _lot_reference_ids(message, reference)
    previous = _recent_context_source(state, mid) or {}
    state['sources'][mid]['reported_yield_pct'] = report['yield_pct']
    if report.get('multiple_bonds'):
        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_INQUIRY_TARGET'})
        return
    if refs and not quote:
        quoted = [q for q in state['quotes'] if q['quote_id'] in refs and q.get('status') == 'active']
        if len(quoted) == 1:
            quote = quoted[0]
    if quote and not (report['bond_code'] or report['bond_name']):
        for key in ('bond_code', 'bond_name', 'market'):
            report[key] = quote['fields'].get(key)
    named = bool(report['bond_code'] or report['bond_name'])
    choices = [
        i for i in _active_inquiries(state)
        if not _is_focus_closed(state, i)
        and (not named or _deal_bond_same(i['fields'], report))
        and (not (refs or reference.get('has_reference')) or _lot_is_referenced(i, refs))
    ]
    if (not named and not refs and not reference.get('has_reference')
            and _num_close(previous.get('reported_yield_pct'), report['yield_pct'])
            and not any(_num_close(i['fields'].get(k), report['yield_pct']) for i in choices
                        for k in ('yield_pct', 'counter_yield_pct'))):
        # 连续复述同一个成交价不能把未报该价的另一券也拍板。未结询价焦点仍然保留。
        choices = []
    if len(choices) > 1:
        same_price = [i for i in choices if any(
            _num_close(i['fields'].get(k), report['yield_pct']) for k in ('yield_pct', 'counter_yield_pct')
        )]
        if len(same_price) == 1:
            choices = same_price
    if len(choices) != 1:
        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_INQUIRY_TARGET'})
        return
    inq = choices[0]
    f = inq['fields']
    for key in ('bond_code', 'market', 'bond_name', 'our_direction'):
        if f.get(key):
            report[key] = f[key]
    own = f.get('volume_wan')
    counter = f.get('counter_volume_wan')
    size = own if own is not None else counter
    if own is not None and counter is not None and not _num_close(own, counter):
        # 盘口量是可供上限。只有已明确的本方委托能在同侧报价容量内完整执行，才能沿用委托量。
        leg = 'ofr' if f.get('our_direction') == 'bid' else 'bid'
        if not (inq.get('created_by_our') and 0 < own < counter
                and f.get('counter_market_quote_id') in (inq.get('related_quote_ids') or ())
                and _num_close(counter, f.get('counter_market_' + leg + '_volume_wan'))):
            size = None
    if (not (report.get('bond_code') or report.get('bond_name')) or f.get('our_direction') not in ('bid', 'ofr')
            or f.get('our_direction_source') == 'default_bid'
            or not size or size <= 0):
        issues.append({'message_id': mid, 'code': 'INCOMPLETE_DEAL_TERMS'})
        return
    before = dict(f)
    for k in ('net_price', 'full_price', 'counter_net_price', 'counter_full_price'):
        f[k] = None
    f.update(yield_pct=report['yield_pct'], counter_yield_pct=report['yield_pct'],
             our_price_form='收益率', counter_price_form='收益率', price_notation='ABSOLUTE')
    _enrich_inquiry_bid_ofr_highlight(inq)
    inq.pop('has_pending_ask', None)
    inq.update(updated_message_id=mid, updated_turn_seq=state['turn_seq'], version=inq['version'] + 1)
    inq['source_message_ids'].append(mid)
    _link_message_entity(state, mid, inq['inquiry_id'])
    targets.append(inq['inquiry_id'])
    deal = _emit_oral_done_deal(state, inq, None, message, deals, items, message['raw_text'],
                                explicit_volume_wan=size, proposal=before)
    report['deal_id'] = deal['deal_id']
    items.append(copy.deepcopy(inq))


def _gvn_accepts_our_single_bid(state: dict, inq: dict, message: dict) -> bool:
    """对手 GVN 须承接本方唯一一笔确定买价和量。中文“给你”按原 B3 只拍板。"""
    # 对原消息整句复核，不能让模型提示或去除否定、条件后的分句触发成交。
    core = _strip_confirm_decor(_ack_core(message.get('raw_text') or ''))
    if not COUNTER_GVN_CONFIRM_RE.fullmatch(core) or not re.search(r'(?<![a-z])(?:gvn|given)(?![a-z])', core, re.I):
        return False
    f = inq['fields']
    if (inq.get('status') not in ('inquiring', 'negotiating') or inq.get('last_proposer') != 'our'
            or inq.get('has_pending_ask') or f.get('our_direction') != 'bid'
            or not (f.get('bond_code') or f.get('bond_name')) or not f.get('volume_wan')
            or f.get('filled_volume_wan') or not any(f.get(k) is not None for k in ('yield_pct', 'net_price', 'full_price'))):
        return False
    recent = state.get('seen_message_ids') or []
    if len(recent) < 2 or recent[-2] != inq.get('updated_message_id'):
        return False
    source = state.get('sources', {}).get(recent[-2]) or {}
    if (source.get('message_direction') != 'sent' or not _same_recent_dialog(source, message, allow_undated=True)
            or (source.get('sender_id') and source['sender_id'] == message.get('sender_id'))
            or any(i is not inq and not _is_focus_closed(state, i) for i in _active_inquiries(state))):
        return False
    offer = _ack_core(source.get('raw_text') or '')
    if (QUESTION_MARKER_RE.search(offer) or CONDITIONAL_RE.search(offer) or ACK_CTX_NEGATION_RE.search(offer)
            or _is_trial_price(offer) or re.search(r'问问|问下|问一下|看看|意向|参考|试探', offer)):
        return False
    return all(f.get('counter_' + key) is None or _num_close(f.get('counter_' + key), f.get(key))
               for key in ('yield_pct', 'net_price', 'full_price', 'volume_wan'))


def _inquiry_counterparty(fields: dict, message: dict) -> tuple[str | None, bool]:
    """沿用询价记录的来源。兼容旧的行情转询价只写入会话对手名、漏记来源的状态。"""
    name = fields.get('counterparty_institution_raw')
    peer = message.get('counterparty_name')
    if not name:
        return peer, bool(peer)
    return name, bool(fields.get('counterparty_institution_from_session', name == peer))


def _ticket_party_fits_inquiry(inquiry: dict, ticket: dict, message: dict) -> bool:
    # 明确的会话机构从询价开始生效。没有这列的历史分笔仍可由不同产品账户补足剩余量。
    if not _dialog_institution(message) and not (inquiry.get('status') == 'matched' and inquiry.get('deal_locked')):
        return True
    name, from_session = _inquiry_counterparty(inquiry['fields'], message)
    return not _opposite_institution_conflict(
        {'counterparty_name': name, 'counterparty_from_session': from_session}, ticket, message,
    )


_OFFER_PRICE_KEYS = ('yield_pct', 'net_price', 'full_price')


def _align_accepted_price(fields: dict, *, from_counter: bool) -> bool:
    """按被接受的一侧整组对齐，保留同报的收益率和现金价，清掉另一侧独有的旧价格。"""
    src, dst = ('counter_', '') if from_counter else ('', 'counter_')
    if not any(fields.get(src + key) is not None for key in _OFFER_PRICE_KEYS):
        return False
    for key in _OFFER_PRICE_KEYS:
        fields[dst + key] = fields.get(src + key)
    form = fields.get('counter_price_form' if from_counter else 'our_price_form') or '收益率'
    if fields.get('yield_pct') is None:
        form = '全价' if fields.get('full_price') is not None else '净价'
    if from_counter:
        fields['our_price_form'] = form
        if form in ('净价', '全价') or fields.get('price_notation') in ('NET_PRICE', 'FULL_PRICE'):
            fields['price_notation'] = {'净价': 'NET_PRICE', '全价': 'FULL_PRICE'}.get(form, 'ABSOLUTE')
    else:
        fields['counter_price_form'] = form
    return True


def _accepted_quote_id(state, order, message):
    """承接明确原档；多档关联不能以列表最后一项代替真实报价依据。"""
    links = order.get('related_quote_ids') or ()
    refs = _lot_reference_ids(message,_build_reference_context(state,message))
    candidates = [q for q in links if q in refs]
    if len(candidates)==1:
        return candidates[0]
    current = order['fields'].get('counter_market_quote_id')
    if current in links:
        return current
    return links[0] if len(links)==1 else None


def _proposal_snapshot(fields):
    """保留成交前双方报价，供同一笔成交的后续确认与改量核对。"""
    return {k: copy.deepcopy(fields[k]) for k in (
        'our_direction', 'our_price_form', 'yield_pct', 'net_price', 'full_price', 'volume_wan',
        'volume_parts_wan', 'counter_price_form', 'counter_yield_pct', 'counter_net_price',
        'counter_full_price', 'counter_volume_wan', 'counter_volume_parts_wan',
    ) if fields.get(k) is not None}


def _close_inquiry_amount(order, quantity, *, formal, stated):
    """一笔成交关闭一次询价。原始报价与本次成交量分开保存，不把差额挂回去。"""
    f = order['fields']
    if quantity and (not order.get('deal_locked') or f.get('volume_wan') is None):
        if not _num_close(f.get('volume_wan'), quantity):
            f.pop('volume_parts_wan', None)
        f['volume_wan'] = quantity
    # 兼容旧页面字段，表示这笔交易的确认量，不用于匹配或计算下一笔。
    if stated and quantity:
        f['filled_volume_wan'] = quantity
    f['remaining_volume_wan'] = 0.0
    if order.get('status') != 'expired':
        order['status'] = 'filled' if formal else 'matched'
    order['deal_locked'] = True
    order.pop('pending_partial', None)
    _enrich_inquiry_bid_ofr_highlight(order)


def _sync_closed_size(order, deal, mid):
    """改单与撤单只刷新该已结案记录的显示。多笔共用父单的旧记录不拼量。"""
    if order.get('closed_deal_ids') or order.get('closed_deal_id') not in (None, deal['deal_id']):
        return
    f = order['fields']
    f['remaining_volume_wan'] = 0.0
    f['filled_volume_wan'] = (0.0 if deal.get('status') in ('withdrawn','cancelled')
                              else deal.get('credited_volume_wan') or 0.0)
    if order.get('status') == 'partial_filled':
        order['status'] = 'filled'
    if deal.get('status') in ('withdrawn','cancelled'):
        return
    if order.get('updated_message_id') != mid:
        order['version'] = int(order.get('version') or 1) + 1
    order['updated_message_id'] = mid
    order['deal_locked'] = True


def _emit_oral_done_deal(
    state: dict,
    inq: dict,
    anc: dict | None,
    message: dict,
    deal_results: list[dict],
    current_items: list[dict],
    evidence_text: str,
    *,
    explicit_volume_wan: float | None = None,
    proposal: dict | None = None,
    accepted_yield: float | None = None,
) -> dict | None:
    """K5 / R7 B5: 口头 done / 成交确认时独立生成成交单（新 deal_id != inquiry_id），成交价量取最后提案方，绝不回写覆盖询价单价量。"""
    mid = message['message_id']
    # 本笔已确认。普通复述不另开单，明确新成交另行分配独立编号。
    prior_deal = next((d for d in reversed(state.get('deals') or [])
                       if d.get('inquiry_id') == inq['inquiry_id']
                       and d.get('status') not in ('withdrawn', 'cancelled')), None)
    if prior_deal:
        state['last_closed_inquiry_id'] = inq['inquiry_id']
        state['last_closed_turn_seq'] = state.get('turn_seq', 0)
        _set_focus(state, None)
        current_items.append(copy.deepcopy(prior_deal))
        _link_message_entity(state, mid, prior_deal['deal_id'])
        return prior_deal
    f = inq['fields']
    our_dir = f.get('our_direction')
    if our_dir not in ('bid', 'ofr') or f.get('our_direction_source') == 'default_bid':
        return None
    deal_id = _alloc_id(state, 'deal', 'bd')
    ex_flag = (
        '行权' if '行权' in (evidence_text or '')
        else ('到期' if re.search(r'到期(?:\s|$|[)）,，*])', evidence_text or '') else f.get('exercise_flag'))
    )
    tenor = f.get('tenor_raw') or (anc or {}).get('tenor_raw')
    clearing = f.get('settlement_raw')
    cp_name, cp_from_session = _inquiry_counterparty(f, message)
    canon_name = (extract_identity_profile(message, state).get('canonical_name') or '华夏理财')
    rel_qid = _accepted_quote_id(state,inq,message)
    src, other = ('counter_', '') if inq.get('last_proposer') == 'counter' else ('', 'counter_')
    deal_v = explicit_volume_wan if explicit_volume_wan is not None else f.get(src + 'volume_wan')
    if deal_v is None:
        deal_v = f.get(other + 'volume_wan')
    # 仅报量时才整组回落到另一侧，不逐字段拼接两笔不同的报价。
    if not any(f.get(src + key) is not None for key in _OFFER_PRICE_KEYS):
        src = other
    deal_y, deal_net, deal_full = (f.get(src + key) for key in _OFFER_PRICE_KEYS)
    p_form_hint = f.get('counter_price_form' if src else 'our_price_form')
    if accepted_yield is not None:
        deal_y, deal_net, deal_full, p_form_hint = accepted_yield, None, None, '收益率'
    p_form, _pv, p_disp = format_deal_price_display(
        deal_y,
        net_price=deal_net,
        full_price=deal_full,
        price_form=p_form_hint,
    )
    deal_fields = {
        'confirmation_stage': 'oral_done',
        'broker_raw': f.get('broker_raw'),
        'leg_no': None,
        'tenor_raw': tenor,
        'bond_code': f.get('bond_code'),
        'market': f.get('market'),
        'bond_name': f.get('bond_name'),
        'yield_pct': deal_y,
        'exercise_flag': ex_flag,
        'exercise_type': ex_flag,
        'is_exercise': True if ex_flag == '行权' else (False if ex_flag == '到期' else None),
        'net_price': deal_net,
        'full_price': deal_full,
        'price_form': p_form,
        'price_display': p_disp,
        'volume_wan': deal_v,
        'settlement_raw': clearing,
        'clearing_time': clearing,
        'seller_raw': (cp_name if our_dir == 'bid' else (canon_name if our_dir == 'ofr' else None)),
        'buyer_raw': (canon_name if our_dir == 'bid' else (cp_name if our_dir == 'ofr' else None)),
        'counterparty_name': cp_name,
        'counterparty_from_session': cp_from_session,
        **{key: f[key] for key in ('our_account_raw', 'counterparty_account_raw') if f.get(key)},
        'our_direction': our_dir,
        'our_direction_cn': ('买入(收券)' if our_dir == 'bid' else ('卖出(出券)' if our_dir == 'ofr' else None)),
    }
    for prefix in (src, other):
        parts = f.get(prefix + 'volume_parts_wan')
        if parts and _num_close(sum(parts), deal_v):
            _set_size_parts(deal_fields, parts)
            break
    enrich_delivery_date_fields(deal_fields, message.get('message_time'))
    deal_entity = {
        'deal_id': deal_id,
        'version': 1,
        'inquiry_id': inq['inquiry_id'],
        'quote_id': rel_qid,
        'status': 'matched',
        'source_message_id': mid,
        'confirmation_stage': 'oral_done',
        'confirmation_chain': [{'stage': 'oral_done', 'message_id': mid}],
        'fields': deal_fields,
        'evidence_text': evidence_text,
    }
    deal_entity['proposal_before_confirmation'] = _proposal_snapshot(proposal if proposal is not None else f)
    stated = bool(explicit_volume_wan is not None and any(v is not None for v in (deal_y, deal_net, deal_full)))
    if deal_v:
        deal_entity['credited_volume_wan' if stated else 'reserved_volume_wan'] = deal_v
    inq['closed_deal_id'] = deal_id
    _close_inquiry_amount(inq, deal_v, formal=False, stated=stated)
    state['last_closed_inquiry_id'] = inq['inquiry_id']
    state['last_closed_deal_id'] = deal_id
    state['last_closed_turn_seq'] = state.get('turn_seq', 0)
    state['last_closed_stage'] = 'oral_done'
    _set_focus(state, None)
    state['deals'].append(deal_entity)
    _remember_new_deal(state, deal_entity)
    deal_results.append(copy.deepcopy(deal_entity))
    current_items.append(copy.deepcopy(deal_entity))
    _link_message_entity(state, mid, deal_id)
    return deal_entity


def _strip_confirm_decor(ln: str) -> str:
    s = re.sub(r'\[/(?:face|pic)/[^\]]+\]', '', ln or '')
    return s.strip(' \t~～!！。.,，、;；')


# ===== 应答语语义（docs/应答语语义口径.md）：纯应答语本身无含义，只由最近上文决定 =====
# 应答语集合：只由确认词与装饰组成、不带价量券。
_PURE_ACK_CN_UNIT = r'(?:好(?:的|滴|嘞|哒|呀|吧|啊|哦)?|ok(?:的|啦|咯)|嗯|行(?:的|吧)?|可以(?:的)?|收到|没问题|也行)'
_PURE_ACK_ASCII_UNIT = r'(?:hao(?:de|d|le|da|ba|ya)?|ok(?:de|la|ay|a)?|ouke|xing(?:de|ba)?|keyi(?:de)?|shoudao|meiwenti|enen|1)'
PURE_ACK_RE = re.compile(
    r'^(?:(?:' + _PURE_ACK_CN_UNIT + r'|(?<![A-Za-z0-9])' + _PURE_ACK_ASCII_UNIT + r'(?![A-Za-z0-9]))[\s,，、.。!！~～]*)+$',
    re.I,
)
# 成交意向（tkn/gvn/要成交的话）。疑问式意向提议（「还要吗」「点不点」「这还出吗」）也算。
ACK_CTX_DEAL_INTENT_RE = re.compile(
    r'(?:^|[\s,，。!！~～0-9]|去|就|可以|那我|帮我|直接|我|你|都|也)点(?:点吧|点|吧|了|一下|掉|不点)?(?=$|[\s,，。!！~～吧了呀哈吗么?？0-9])'
    r'|(?<![需重主只想将紧概纲])要(?!求|是|点)'
    r'|拿(?!不)|(?<![请审])收(?!到|益|盘|藏|货)'
    r'|给你|给我|给偶|出给|(?<![出供])给\s*\d'
    r'|(?<![发退演外支])出(?=\s*\d|$|吗|么|不|吧|了|[?？~～!！])|(?<![买])卖(?!不)|(?<![卖])买(?!不)'
    r'|(?<![A-Za-z])(?:tkn|taken|gvn|given|done)(?![A-Za-z])'
    r'|(?<![市场最新昨日今日二级中介外围同业未没不])成交'
    r'|(?:^|[\s,，])走(?:吧|了)?\s*$',
    re.I,
)
# 确定性修改：改 + 要素，或 要素 + 改为/更正为 + 新值
ACK_CTX_MODIFY_RE = re.compile(
    r'改(?:户|账户|量|价|清算|交割|对手|机构|行权|到期|成交)'
    r'|(?:户名|账户|户|数量|量|价格|收益率|价|清算|交割|对手|机构|行权)\s*(?:改为|改成|改到|更正为|更正成|换成|换为)'
    r'|更正为|更正成'
)
# 否定或撤回（先去掉「A不A」疑问结构，如「要不要」「点不点」）
ACK_CTX_NEGATION_RE = re.compile(
    r'不|没|别|未|算了|无法|作废|撤|(?<![A-Za-z])ref(?![A-Za-z])|REF!',
    re.I,
)
_DOCUMENT_OBJECT = (
    r'资料|材料|文件|文档|附件|清单|表格|截图|联系方式|电话|邮箱|要素|'
    r'单据|凭证|合同|(?:确认|询价|报价|交易|成交|结算|指令|回执)(?:单|表|书|函)'
)
_DOCUMENT_OBJECT_RE = re.compile(_DOCUMENT_OBJECT)
_ACK_PROCESS_RE = re.compile(
    _DOCUMENT_OBJECT + r'|流程|资格|准入|入库|出库|开户|权限|额度审批|申请|送审|报批|审批|审核|登记|盖章|'
    r'准备|打算|安排|办理|会议|例会|会务|(?:开|参加|组织|主持)[\u4e00-\u9fff]{0,8}会|稍等|等一下|稍后|'
    r'(?:我|帮|先|再|给[我你]|去)(?:问|看|查|核实|确认|了解)(?:一?下|问|看|查)|'
    r'(?:转|发|递|寄|交)给(?:我|你|偶)|'
    r'(?:要求|必要|需要|重要|主要|摘要|收集|收件|收到|拿到)(?!\d)'
)
_ACK_TASK_AFTER_MODAL = re.compile(
    r'\s*(?:去|先|再|等|找|问|看|确认|核实|申请|办理|开通|开票|'
    r'参加|请示|登记|填报|填写|交付|提交|传递|发送|查询|核对|汇报|报备|沟通|处理)'
)


def _document_request(clause: str) -> bool:
    """传递文件和资料的动作不构成债券买卖，明确另报交易要素的分句单独处理。"""
    return bool(
        _DOCUMENT_OBJECT_RE.search(clause) and re.search(r'给|拿|收|要(?!素)|发|转|寄|递|传|送', clause)
        and not re.search(r'改|更正|变更|撤|取消|作废|净价|全价|收益率|\d[%万亿]|\d\.\d|bid|ofr|done|tkn|gvn', clause, re.I)
    )


def _ack_trade_intent(text: str) -> bool:
    """交易动作须有交易语义。准备办理、转交资料等过程性话语不能让下一句应答拍板。"""
    for clause in re.split(r'[，,。；;！!\n]+', text):
        ask = re.search(r'[?？]', clause)
        if ask and _is_consider_request(clause[ask.end():]):
            clause = clause[:ask.end()]
        clause = re.sub(r'\s*(?:老板|老师|经理|师傅|领导|老哥|大哥|大姐|哥|姐|总|亲)[呀啊哈?？\s]*$', '', clause)
        process = _ACK_PROCESS_RE.search(clause)
        for action in ACK_CTX_DEAL_INTENT_RE.finditer(clause):
            if process and action[0].lower() not in ('done', 'tkn', 'taken', 'gvn', 'given'):
                continue
            # “要、拿”也会引出办理动作。不能因为交易方向词后跟产品或账户就否定真实意向。
            if action[0] in ('要', '拿') and _ACK_TASK_AFTER_MODAL.match(clause, action.end()):
                continue
            return True
    return False


def _ack_core(text: str) -> str:
    s = strip_broker_decor(strip_placeholder_noise(norm_spot_text(text or ''))).strip()
    return s


def _strip_emoji_tokens(s: str) -> str:
    """去掉图片/表情占位（[/pic/..]、[/face/..]、微信文字表情 [微笑]）。"""
    s = re.sub(r'\[/(?:face|pic)/[^\]]+\]', '', s or '')
    return re.sub(r'\[[\u4e00-\u9fffA-Za-z]{1,8}\]', '', s)


def _is_pure_ack(text: str) -> bool:
    """只由确认词和装饰组成、不带价量券的短句（好/好的/OK/1/11/嗯/行/可以/收到/没问题 …）。"""
    s = _ack_core(text)
    if not s or '\n' in s.strip():
        return False
    s = _strip_emoji_tokens(s).strip()
    # 先按长度粗筛：尾部语气词剥离是逐位置回溯，超长串（如上千个「啊」后跟一个非装饰字）会退化成平方级。
    if len(s) > 96:
        return False
    s = re.sub(r'[呀啊哈哦喔嘛呢啦哇咯]+(?=[\s,，、.。!！~～]*$)', '', s).strip()
    if not s or len(s) > 48:
        return False
    # 超过 6 个连续 1 视为数字串/编号而非应答语，先折叠重复字符彻底消除嵌套量词 ReDoS
    if re.search(r'1{7,}', s):
        return False
    folded = re.sub(r'嗯+', '嗯', s)
    folded = re.sub(r'(?<![A-Za-z0-9])1{2,6}(?![A-Za-z0-9])', '1', folded)
    folded = re.sub(r'(?i)(?<![A-Za-z0-9])o+k+(?=[\s,，、.。!！~～的啦咯]|$)', 'ok', folded)
    return bool(PURE_ACK_RE.fullmatch(folded))


# 单要素应答（docs/应答语语义口径.md 第 2 节第 1 条）：「要素名 + 应答词」（价格OK、价可以、量没问题、这个价可以…）
# 只认可了一个要素，一律不算确认成交、不拍板，不论此前是否已有别的要素谈妥；不改状态、价量。模型判成确认的，规则层否决。
PARTIAL_ELEMENT_ACK_RE = re.compile(
    r'^(?:这个|这|那个|那|你的|你这个|你这|你那个|你那|我这边|我这)?'
    r'(?:净价|全价|价格|价位|价钱|价|收益率|利率|点位|数量|量|金额|规模|期限|清算速度|清算|交割)'
    r'(?:上|方面|这块|这边|的话)?(?:也|都|是|就|我|我们|这边)*'
    r'(?:ok(?:k+|de|la|ay|a|的|啦)?|hao(?:de|d|le|da|ba|ya)?|ouke|xing(?:de|ba)?|keyi(?:de)?|shoudao|meiwenti|enen|可以(?:的|啊|呀)?|行(?:的|吧)?|没问题|没毛病|合适|也行|好的?|对的?|同意|认可|能接受|接受|满足|ok没问题)'
    r'$',
    re.I,
)


def _is_partial_element_ack(text: str) -> bool:
    """整条消息是单要素应答（价格OK、价可以、量没问题、这个价可以…）。中介名、表情、标点、语气词视为装饰。"""
    s = _ack_core(text)
    if not s or '\n' in s.strip():
        return False
    s = _strip_emoji_tokens(s)
    if len(s) > 96:
        return False
    s = re.sub(r'[\s,，、.。!！~～]+', '', s)
    s = re.sub(r'[呀啊哈哦喔嘛呢啦哇咯]+$', '', s)
    return bool(s) and bool(PARTIAL_ELEMENT_ACK_RE.fullmatch(s))


def _is_decor_only(text: str) -> bool:
    s = _ack_core(text)
    s = _strip_emoji_tokens(s)
    return not re.search(r'[0-9A-Za-z\u4e00-\u9fff]', s)


# 我方成交用语的方向语义（与对手侧 tkn/gvn/给我/给你 对称）：卖出=给你/出给你/卖给你/gvn；买入=给我/要/点/拿/收/tkn。
OUR_SELL_DEAL_WORD_RE = re.compile(r'给你|卖给你|(?<![A-Za-z])(?:gvn|given)(?![A-Za-z])', re.I)
OUR_BUY_DEAL_WORD_RE = re.compile(
    r'给我|给偶|(?<![需重主只想将紧概纲])要(?!求|是|点|不)|拿(?!不)|(?<![请审])收(?!到|益|盘|藏|货|不)|(?<![一重快差半有])点(?!位|心|数|评|不)|(?<![A-Za-z])(?:tkn|taken)(?![A-Za-z])',
    re.I,
)


def _our_deal_word_direction(ln: str) -> str | None:
    """我方成交用语隐含的我方方向：只命中卖出词→ofr，只命中买入词→bid，都不命中或都命中→None。"""
    s = ln or ''
    sell = bool(OUR_SELL_DEAL_WORD_RE.search(s))
    buy = bool(OUR_BUY_DEAL_WORD_RE.search(s))
    if sell and not buy:
        return 'ofr'
    if buy and not sell:
        return 'bid'
    return None


def _remember_direction_conflict(state: dict, mid) -> None:
    """记下触发方向矛盾的消息：它不是有效的成交意向，其后的应答语不能再按它拍板。"""
    lst = state.setdefault('direction_conflict_message_ids', [])
    if str(mid) not in lst:
        lst.append(str(mid))
    del lst[:-30]


def _flag_our_direction_conflict(issues, gate_reasons, intents, target_inquiry_ids, attribution_records, rep, *, mid, inq, our_direction, implied, ln, lvl, state=None) -> None:
    if state is not None:
        _remember_direction_conflict(state, mid)
    issues.append({
        'message_id': mid,
        'code': 'OUR_DIRECTION_CONFLICT',
        'inquiry_id': inq['inquiry_id'],
        'our_direction': our_direction,
        'our_implied_direction': implied,
    })
    gate_reasons.append('OUR_DIRECTION_CONFLICT')
    if rep is not None:
        rep.gate('OUR_DIRECTION_CONFLICT', speech_act='HOLD_CHAT')
    if 'ACK' not in intents:
        intents.append('ACK')
    target_inquiry_ids.append(inq['inquiry_id'])
    attribution_records.append((lvl, f"我方「{(ln or '')[:12]}」隐含的方向 {implied} 与我方已定方向 {our_direction} 矛盾：不翻转、不拍板，记风险"))


def _recent_context_source(state: dict, current_mid: str) -> dict | None:
    """最近上文：本句之前最近一条有内容的消息（任一方）。跳过空消息、纯装饰、纯应答语、请对方考虑类透明语与纯点券名。"""
    for s_mid, src in reversed(list((state.get('sources') or {}).items())):
        if str(s_mid) == str(current_mid):
            continue
        if src.get('ignored_reason'):
            return None
        raw = str((src or {}).get('raw_text') or '')
        if (not raw.strip() or _is_decor_only(raw) or _is_pure_ack(raw)
                or src.get('reference_price_only') or _is_consider_request(raw)
                or _bond_only_keys(state, raw) is not None):
            continue
        return src
    return None


def _classify_ack_context(
    state: dict,
    src: dict | None,
    *,
    designated: set[str] | None = None,
) -> tuple[str, str, str | None]:
    """最近上文分类器。返回 (类别, 理由, 修改目标 id)。

    判定顺序：
      1. 无上文 → OTHER
      2. 撤回消息（[withdraw msg]）→ OTHER
      3. 正式成交单（解析出成交明细）→ DEAL_DONE（成交已入账，应答只是知悉，不再拍板）
      4. 确定性修改且未被否定 → MODIFY（目标唯一时确认修改；不唯一时降为 OTHER）
      5. 否定/撤回/条件句 → OTHER
      6. 成交意向（含疑问式意向提议）→ DEAL_INTENT
      7. 其他（委托/过程性、纯行情、闲聊）→ OTHER
    """
    if not src:
        return 'OTHER', '无最近上文', None
    if src.get('observed_market'):
        return 'OTHER', '上文为市场价格转述', None
    if src.get('priced_take_request'):
        return 'DEAL_INTENT', '对手提出带价点券请求', src['priced_take_request'].get('inquiry_id')
    if src.get('bond_info_only'):
        return 'OTHER', '上文只提供债券身份', None
    raw = norm_spot_text(str(src.get('raw_text') or ''))
    if src.get('invalid_terms'):
        return 'OTHER', '上文的交易要素尚未核实', None
    if raw.lstrip().startswith('[withdraw msg]'):
        return 'OTHER', '上文是撤回消息', None
    if str(src.get('message_id')) in set(state.get('direction_conflict_message_ids') or []):
        return 'OTHER', '上文成交用语与已定方向矛盾（未拍板）', None
    core = _ack_core(raw)
    linked = list((state.get('message_quote_links') or {}).get(str(src.get('message_id')), []) or [])
    if '_ack_clause_targets' in src:
        linked = [k for k in linked if k in src['_ack_clause_targets']]
    linked_inqs = list(dict.fromkeys(x for x in linked if str(x).startswith('si-')))
    if designated:
        # 指定标的时只认该券的询价：哪怕上文只关联一张询价也要核对券身份；核对后为空就没有上下文询价，不回退原列表。
        narrowed_inqs = []
        for x in linked_inqs:
            inq_obj = _inquiry_by_id(state, x)
            if inq_obj is not None:
                inf = inq_obj.get('fields') or {}
                if _bond_identity_keys(inf.get('bond_code'), inf.get('bond_name')) & designated:
                    narrowed_inqs.append(x)
        linked_inqs = narrowed_inqs
    ctx_inq_id = linked_inqs[0] if len(linked_inqs) == 1 else None
    if designated and not ctx_inq_id and not linked:
        # 上文未写入 message_quote_links（如纯问句「25国开01 还要吗」），按指定标的在活跃询价中找唯一匹配
        active_for_designated = [
            i['inquiry_id'] for i in _active_inquiries(state)
            if _bond_identity_keys((i.get('fields') or {}).get('bond_code'), (i.get('fields') or {}).get('bond_name')) & designated
        ]
        if len(active_for_designated) == 1:
            ctx_inq_id = active_for_designated[0]
    if src.get('reported_yield_pct') is not None or parse_deal_tickets(
        core,
        message_direction=src.get('message_direction'),
        identity_profile=extract_identity_profile(state=state),
        **_ticket_institutions(src),
    )[0]:
        return 'DEAL_DONE', '上文是正式成交单', None
    q_free = re.sub(r'(\S)不\1', r'\1', core)
    negated = bool(ACK_CTX_NEGATION_RE.search(q_free)) or bool(CONDITIONAL_RE.search(core))
    if ACK_CTX_MODIFY_RE.search(core) and not negated:
        targets = [x for x in linked if str(x).startswith(('si-', 'bd-', 'sd-'))]
        if designated:
            narrowed_targets = []
            for x in targets:
                ent = _inquiry_by_id(state, x) if str(x).startswith('si-') else _deal_by_id(state, x)
                if ent is not None:
                    ef = ent.get('fields') or {}
                    if _bond_identity_keys(ef.get('bond_code'), ef.get('bond_name')) & designated:
                        narrowed_targets.append(x)
            targets = narrowed_targets
        if len(set(targets)) == 1:
            return 'MODIFY', f"上文是确定性修改：{core[:30]}", targets[0]
        return 'OTHER', f"上文修改目标不唯一：{core[:30]}", None
    if negated:
        return 'OTHER', f"上文是否定/撤回/条件句：{core[:30]}", None
    # 新一轮退价报量的“出”描述报盘方向。没有另一方议价证据，简单应答不能将其拍板。
    if (re.search(r'(?:退|让)(?:到|至)?\s*\d+(?:\.\d+)?\s*(?:再|继续)?\s*(?:出|收)\s*\d',core)
            and not _proposal_answers_open_offer(state,src,ctx_inq_id)
            and not re.search(r'成交|done|tkn|gvn|给你|给我|我点|我拿',core,re.I)):
        return 'OTHER','上文是新的报盘，尚无对侧承接依据',None
    if (_AT_TRADE_OFFER.search(core) and ctx_inq_id
            and _proposal_answers_open_offer(state, src, ctx_inq_id)):
        return 'DEAL_INTENT', '以成交价明确报卖的议价提议', ctx_inq_id
    if MARKET_TRADE_REF_RE.search(core) and not re.search(r'点|要|拿|给你|给我|tkn|gvn', core, re.I):
        return 'OTHER', f"上文是市场成交参考：{core[:30]}", None
    if _ack_trade_intent(core):
        if designated and not ctx_inq_id:
            return 'OTHER', f"指定标的在该上文无唯一询价目标：{core[:30]}", None
        return 'DEAL_INTENT', f"上文是成交意向：{core[:30]}", ctx_inq_id
    if _is_negotiation_proposal(core) and _proposal_answers_open_offer(state, src, ctx_inq_id):
        return 'DEAL_INTENT', f"上文是议价提议（报价/报量）：{core[:30]}", ctx_inq_id
    return 'OTHER', f"上文无成交意向/确定性修改：{core[:30]}", None


def _is_negotiation_proposal(core: str) -> bool:
    """议价提议：一方报出确定的价或量（「1.78 7000」「79也行」「2.71 2000」「给 1500w」），对其应答即接受。
    不含：纯行情/格式化盘口（期限、斜杠双边、估值票面等元数据）、多行批量、疑问句。"""
    s = _DURATION_RE.sub(' ', _strip_emoji_tokens(core or '')).strip()
    if not s or '\n' in s or QUESTION_MARKER_RE.search(s):
        return False
    if TENOR_TOKEN_RE.search(s) or re.search(r'/|中债|中证|估值|票面|久期|发行|余额|到期日|行权日', s):
        return False
    # 券码、券名里的数字不是报价报量（如只点名「25光创K1」）
    s = re.sub(r'(?<![0-9])\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?(?![0-9])', ' ', s, flags=re.I)
    s = NEW_BOND_NAME_RE.sub(' ', s)
    # 产品户名里的编号（「西藏111」「中诚信托配置3号」）也不是报价报量
    s = ACCOUNT_KEYWORDS_RE.sub(' ', s)
    return bool(re.search(
        r'(?<![0-9.])\d\.\d{1,4}(?![0-9])'
        r'|(?<![0-9.])\d{2,4}(?![0-9.%])'
        r'|(?<![0-9.])\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿|万)(?![A-Za-z])',
        s,
        re.I,
    ))


def _proposal_answers_open_offer(state: dict, src: dict | None, ctx_inq_id: str | None) -> bool:
    """议价提议只在「对方已有报价或报量」的在谈询价上才算可被应答接受的还价；
    首次挂出的询价（如「78 bid」，对手还没报过价）被回「收到」只是知悉。"""
    inq = _inquiry_by_id(state, ctx_inq_id) if ctx_inq_id else None
    if inq is None:
        return False
    f = inq.get('fields') or {}
    if (src or {}).get('message_direction') == 'received':
        return f.get('yield_pct') is not None or f.get('volume_wan') is not None
    return f.get('counter_yield_pct') is not None or f.get('counter_volume_wan') is not None


# 「请对方考虑上一条提议」的话（你看看/你看下/看下呢/你考虑下/您看看…）：找最近上文时透明。「我看看/我问问」不算。
ACK_CTX_CONSIDER_RE = re.compile(
    r'^(?:你|您|你们)?(?:再)?(?:看看|看下|看一下|瞧瞧|矅矅|考虑下|考虑一下|考虑考虑|斟酌下|斟酌一下)(?:呢|吧|哈|啊|呀|哈)?$'
)


def _is_consider_request(text: str) -> bool:
    s = _strip_emoji_tokens(_ack_core(text))
    s = re.sub(r'[\s,，、.。!！~～?？]+', '', s)
    return bool(s) and bool(ACK_CTX_CONSIDER_RE.fullmatch(s))


def _bond_identity_keys(code: str | None, name: str | None) -> set[str]:
    keys = set()
    if code:
        keys.add(_bond_key(code, None))
    if name:
        keys.add(_bond_key(None, name))
    return keys


def _bond_only_keys(state: dict, text: str) -> set[str] | None:
    """整条消息只有券名或券码（可带装饰/中介名）时返回该券的身份键集合，否则返回 None。"""
    s = _strip_emoji_tokens(_ack_core(text)).strip()
    if not s or '\n' in s:
        return None
    keys: set[str] = set()
    chars = list(s)
    ancs, spans = _match_explicit_bonds_in_text(state, s)
    for a in ancs:
        keys |= _bond_identity_keys(a.get('bond_code'), a.get('bond_name'))
    code, _mkt, name, nspans = _extract_new_bond_from_line(s)
    keys |= _bond_identity_keys(code, name)
    for a, b in [*spans, *nspans]:
        for k in range(max(0, a), min(len(chars), b)):
            chars[k] = ' '
    rest = re.sub(r'\(\s*(?:\.(?:SH|SZ|IB|BJ))?\s*\)|\.(?:SH|SZ|IB|BJ)', ' ', ''.join(chars), flags=re.I)
    if not keys or re.search(r'[0-9A-Za-z\u4e00-\u9fff]', rest):
        return None
    return keys


def _mentioned_bond_keys(state: dict, text: str) -> set[str]:
    """只取本行点名的券，不引入同一消息其他行关联的询价。"""
    raw = _ack_core(text)
    code, _, name, _ = _extract_new_bond_from_line(raw)
    keys = _bond_identity_keys(code, name)
    anchors, _ = _match_explicit_bonds_in_text(state, raw)
    for anchor in anchors:
        keys |= _bond_identity_keys(anchor.get('bond_code'), anchor.get('bond_name'))
    return keys


def _source_bond_keys(state: dict, mid: str, src: dict) -> set[str]:
    """一条历史消息涉及的券：它关联的询价/行情，加上原文里点名的券。"""
    keys = _mentioned_bond_keys(state, str((src or {}).get('raw_text') or ''))
    linked = set(str(x) for x in ((state.get('message_quote_links') or {}).get(str(mid), []) or []))
    if linked:
        for ent in [*(state.get('inquiries') or []), *(state.get('quotes') or [])]:
            if str(ent.get('inquiry_id') or ent.get('quote_id')) in linked:
                f = ent.get('fields') or {}
                keys |= _bond_identity_keys(f.get('bond_code'), f.get('bond_name'))
    return keys


def _resolve_ack_context_with_source(state: dict, current_mid: str) -> tuple[str, str, str | None, dict | None]:
    """按最近上文裁定应答语含义，同时返回命中的上文 source 记录以便检查发言方方向。"""
    designated: set[str] | None = None
    designated_scan = 0
    for s_mid, src in reversed(list((state.get('sources') or {}).items())):
        if str(s_mid) == str(current_mid):
            continue
        if src.get('ignored_reason'):
            return 'OTHER', '无可承接的上文', None, src
        raw = str((src or {}).get('raw_text') or '')
        clauses = src.get('clause_links')
        if clauses:
            # 引用整条仍能看见所有动作。普通应答只承接末句，不允许第一句的动词给第二句授权。
            tail = clauses[-1]
            low, high = tail.get('start'), tail.get('end')
            if (tail.get('status')=='review' or type(low) is not int or type(high) is not int
                    or not 0 <= low < high <= len(raw)):
                return 'OTHER', '上文末句未能核实', None, src
            raw = raw[low:high]
            src = dict(src,raw_text=raw,_ack_clause_targets=tail.get('target_ids') or [])
            if tail.get('action') in ('keep','cancel','ticket'):
                return 'OTHER', '上文末句没有待接受的提议', None, src
        if not raw.strip() or _is_decor_only(raw) or _is_pure_ack(raw):
            continue
        if _is_consider_request(raw):
            continue
        bkeys = _bond_only_keys(state, raw)
        if bkeys is not None:
            if designated is None:
                designated = bkeys
            continue
        if designated is not None:
            designated_scan += 1
            if designated_scan > 15:
                break
            if not (_source_bond_keys(state, s_mid, src) & designated):
                continue
            kind, why, tgt = _classify_ack_context(state, src, designated=designated)
            if kind in ('DEAL_INTENT', 'MODIFY'):
                return kind, f"指定标的回溯到该券最近提议，{why}", tgt, src
            return 'OTHER', f"指定标的最近一次上文不是有效提议：{why}", None, src
        kind, why, tgt = _classify_ack_context(state, src)
        return kind, why, tgt, src
    if designated is not None:
        return 'OTHER', '指定标的无有效提议', None, None
    return 'OTHER', '无最近上文', None, None


def _resolve_ack_context(state: dict, current_mid: str) -> tuple[str, str, str | None]:
    """按最近上文裁定应答语含义。找上文时跳过：空消息、纯装饰、纯应答语，以及两类透明消息：
    (1) 请对方考虑上一条提议的话（你看看/你考虑下…）：继续回溯到被请考虑的提议；
    (2) 只有券名/券码的消息：视为指定标的，回溯到该券最近一次有效提议（成交意向或确定性修改），该券无提议时按 OTHER。"""
    return _resolve_ack_context_with_source(state, current_mid)[:3]


def _resolve_pure_ack_with_source(state: dict, message: dict) -> tuple[str, str, str | None, dict | None] | None:
    """整条消息是纯应答语时，按最近上文裁定其含义并附带命中上文；提议方自己应答 DEAL_INTENT 一律拒绝（RULE-P1-4）。"""
    if not _is_pure_ack(str(message.get('raw_text') or '')):
        return None
    kind, why, tgt, src = _resolve_ack_context_with_source(state, str(message.get('message_id')))
    cur_dir = message.get('message_direction')
    if (
        kind == 'DEAL_INTENT'
        and isinstance(src, dict)
        and src.get('message_direction') in ('sent', 'received')
        and cur_dir in ('sent', 'received')
        and src.get('message_direction') == cur_dir
    ):
        return 'OTHER', '提议方自己应答不算确认（RULE-P1-4）', None, src
    return kind, why, tgt, src


def _resolve_pure_ack(state: dict, message: dict) -> tuple[str, str, str | None] | None:
    """整条消息是纯应答语时，按最近上文裁定其含义；否则返回 None（走正常解析）。"""
    res = _resolve_pure_ack_with_source(state, message)
    return res[:3] if res is not None else None


def _classify_speech_act(ln: str, is_sent: bool) -> tuple[str | None, str | None, float | None]:
    """R7: 言语行为分类（PURE_CONFIRM B1~B5/BROKER_HIT、STAND_FIRM、CONDITIONAL、NEGATION、HOLD_CHAT）。"""
    core = _strip_confirm_decor(ln)
    if not core:
        return None, None, None
    if CONDITIONAL_RE.search(core):
        return 'CONDITIONAL', None, None
    if HOLD_FIRM_RE.search(core) and not re.search(r'\d', core):
        return 'STAND_FIRM', None, None
    if (
        CONFIRM_NEGATION_GUARD_RE.search(core)
        and not re.search(r'\d', core)
        and not (is_sent and (AVAILABILITY_ASK_RE.search(core) or _parse_fuzzy_inquiry_utterance(core, 'sent') is not None))
    ):
        return 'NEGATION', None, None
    m_done = ORAL_DONE_RE.fullmatch(core)
    if m_done:
        v_tok = m_done.group(1) or m_done.group(2)
        v_val = parse_volume_expr(v_tok)[0] if v_tok else None
        if v_tok and v_val is None and not re.search(r'[A-Za-z万亿元+,]', v_tok):
            return None, None, None
        return 'PURE_CONFIRM', 'B5', v_val
    if not is_sent:
        m_bh = BROKER_HIT_RE.fullmatch(core)
        if m_bh:
            return 'PURE_CONFIRM', 'BROKER_HIT', parse_single_volume(m_bh.group(1))
    if is_sent and OUR_TAKE_BID_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B1', None
    if is_sent and (core == '给' or OUR_HIT_OFR_CONFIRM_RE.fullmatch(core)):
        return 'PURE_CONFIRM', 'B2', None
    if not is_sent and (core == '要' or COUNTER_TKN_CONFIRM_RE.fullmatch(core)):
        return 'PURE_CONFIRM', 'B3_TKN', None
    if not is_sent and (core == '给' or COUNTER_GVN_CONFIRM_RE.fullmatch(core)):
        return 'PURE_CONFIRM', 'B3_GVN', None
    if not is_sent and COUNTER_EXEC_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B3', None
    if CONTEXTUAL_AGREE_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B4', None
    if ACK_ONLY_RE.match(core):
        return 'HOLD_CHAT', None, None
    return None, None, None


_ALLOC_VOLUME_RE = re.compile(r'(?<![0-9A-Za-z.])(\d+(?:\.\d+)?)\s*(kw|k|ed|e|w|千万|亿元|万元|亿|万)(?![A-Za-z0-9])', re.I)
_ALLOC_REMAINDER_RE = re.compile(
    r'(?:剩下(?:的)?|剩余(?:的)?|其余(?:的)?|其他(?:的)?)\s*(?:全部|都|全)?\s*放(?:在|到)?\s*([A-Za-z\u4e00-\u9fff][A-Za-z0-9\u4e00-\u9fff\-（）()]{1,20})'
)
_ALLOC_SEP_CHARS = set(' \t、,，;；。/')
_DEAL_SUPPLEMENT_KEYS = ('our_account_raw', 'account_allocations', 'account_allocation_message_id')

_TICKET_ADMIN_LINE = re.compile(
    r'^(?:(?:所属)?(?:部门|工号|联系人|经办|询价留痕|留痕|交易员|操作员|资金账号|银行账号|账户编号|客户号|'
    r'交易商|联系电话|电话|手机|联系方式|席位|座席|约定号|联行号|产品编号|证件号|QT)'
    r'(?:代码|号码|编号|姓名|名称|号)?\s*[:：\s])'
    r'|(?:交易员|营业部|业务部|部门|会员|联络|联系|电话|手机|专户编号|席位|座席|证券|交易代码|经办|QT).{0,24}(?<!\d)\d{5,}(?!\d)'
    r'|(?<!\d)\d{5,}(?!\d).{0,24}(?:联系人|电话|手机|经办|交易员|交易商|证券|部门|业务部|营业部|席位|座席|QT)', re.I,
)


def _receipt_transcript(remainder, ticket, offset):
    """回单前的编号对话只作本笔过程证据。没有发言方、成交和应答，或另有券时保留原行。"""
    prefix = remainder[:offset]
    if ticket.get('confirmation_stage') != 'broker_ticket' or ')' not in prefix:
        return remainder
    start = offset
    named = done = ack = speaker = False
    for line in reversed(prefix.splitlines(keepends=True)):
        if not line.strip():
            start -= len(line)
            continue
        mark = re.match(r'^\s*\(?\d{1,3}\s*(本方|我方|对方|经纪商)?\)\s*[:：]?\s*', line)
        if not mark:
            break
        body = line[mark.end():].strip()
        names = list(_bond_name_matches(body, NEW_BOND_NAME_RE))
        codes = list(BOND_CODE_FULL_RE.finditer(body))
        if (len(names) > 1 or len(codes) > 1
                or any(m[1] != ticket.get('bond_code') or ticket.get('market') not in (None, m[2].upper()) for m in codes)
                or any(_norm_bond_name_key(m[0]) != _norm_bond_name_key(ticket.get('bond_name')) for m in names)):
            break
        named |= bool(names or codes)
        speaker |= bool(mark[1])
        done |= bool(ORAL_DONE_RE.fullmatch(body))
        ack |= _is_pure_ack(body)
        start -= len(line)
    if named and speaker and done and ack:
        return remainder[:start] + ' ' * (offset - start) + remainder[offset:]
    return remainder


def _receipt_details(remainder: str, tickets: list[dict], parties: set | None = None) -> tuple[str, list[dict]]:
    """只移除完整明细和联系资料。独立报价、改口、其他业务句仍走原路径。"""
    if not tickets or not remainder.strip():
        return remainder, []
    entries, kept = [], []
    current_party = None
    for line in remainder.splitlines():
        text = line.strip()
        heading = _TICKET_ALLOCATION_HEADING.fullmatch(text)
        if heading:
            current_party = heading['party'] or None
            if parties is not None and heading['party']:
                parties.add(heading['party'])
            continue
        if text and not _TICKET_NON_ACCOUNT.search(text):
            parts = list(_TICKET_ALLOCATION_LINE.finditer(text))
            if parts and not _TICKET_ALLOCATION_LINE.sub('', text).strip(' \t*＊、,，;；/。'):
                amounts = [parse_single_volume(part['amount'].replace(',', '')) for part in parts]
                if all(value and value > 0 for value in amounts):
                    for part, value in zip(parts, amounts):
                        item = {'account': part['account'].strip(), 'volume_wan': value}
                        if current_party:
                            item['_party'] = current_party
                        entries.append(item)
                    continue
        if (_TICKET_ADMIN_LINE.search(text)
                and not re.search(r'\d{6,9}\.(?:IB|SZ|SH)|bid|ofr|offer|买入|卖出|出给|成交|更正|修改|净价|全价', text, re.I)):
            continue
        kept.append(line)
    return '\n'.join(kept).strip(), entries


def _allocation_party_owner(party: str | None, direction: str | None) -> str | None:
    if not party or direction not in ('bid', 'ofr'):
        return None
    if party[0] in ('买', '卖'):
        return 'our' if direction == ('bid' if party[0] == '买' else 'ofr') else 'counterparty'
    return 'our' if party[0] in ('本', '我') else 'counterparty'


def _attach_receipt_allocations(state, message, entries, parties, deals, deal_results, message_items,
                                amendment_results, issues):
    """只绑定当轮唯一的成交。本方与对手方分户明细各自独立核对合计，待核分配单独保存。"""
    mid = message['message_id']
    links = state['message_quote_links'].get(mid, ())
    linked = [d for d in _live_deals(state) if d['deal_id'] in links]
    if len(deals) != 1 or len(linked) != 1:
        issues.append({'message_id': mid, 'code': 'DEAL_ALLOCATION_TARGET_UNRESOLVED',
                       'reason': '分配未能对应唯一成交，未修改其他交易'})
        return
    deal = linked[0]
    fields = deal['fields']
    profile = extract_identity_profile(message, state)
    direction = fields.get('our_direction')
    deal_vol = Decimal(str(fields.get('volume_wan') or 0))

    # 按章节标题或归属将本方/对方明细拆组，避免两边各 1 亿相加成 2 亿误报量冲突。
    groups: list[tuple[str | None, list[dict]]] = []
    if any(item.get('_party') for item in entries):
        by_owner: dict[str | None, list[dict]] = {}
        order: list[str | None] = []
        for item in entries:
            owner = _allocation_party_owner(item.get('_party'), direction)
            clean_item = {'account': item['account'], 'volume_wan': item['volume_wan']}
            if owner not in by_owner:
                by_owner[owner] = []
                order.append(owner)
            by_owner[owner].append(clean_item)
        groups = [(o, by_owner[o]) for o in order]
    else:
        clean_entries = [{'account': item['account'], 'volume_wan': item['volume_wan']} for item in entries]
        owners = {_allocation_party_owner(p, direction) for p in parties}
        owners.discard(None)
        if not owners and direction in ('bid', 'ofr') and len(clean_entries) >= 2:
            own_part = [e for e in clean_entries if classify_institution_tier(e['account'], profile) > 0]
            other_part = [e for e in clean_entries if classify_institution_tier(e['account'], profile) == 0]
            if (own_part and other_part
                    and sum(Decimal(str(e['volume_wan'])) for e in own_part) == deal_vol
                    and sum(Decimal(str(e['volume_wan'])) for e in other_part) == deal_vol):
                groups = [('our', own_part), ('counterparty', other_part)]
        if not groups:
            if not owners and all(classify_institution_tier(item['account'], profile) > 0 for item in clean_entries):
                owners.add('our')
            assigned = next(iter(owners)) if len(owners) == 1 and direction in ('bid', 'ofr') else None
            groups = [(assigned, clean_entries)]

    before = copy.deepcopy(fields)
    changed = False
    resolved_any = False
    for assigned, grp_entries in groups:
        amount = sum(Decimal(str(item['volume_wan'])) for item in grp_entries)
        names = list(dict.fromkeys(item['account'] for item in grp_entries))
        if assigned is None and all(classify_institution_tier(name, profile) > 0 for name in names) and direction in ('bid', 'ofr'):
            assigned = 'our'
        if (assigned == 'our' and fields.get('counterparty_account_raw') in names
                or assigned == 'counterparty' and fields.get('our_account_raw') in names):
            assigned = None
        code = None
        if amount != deal_vol:
            code, reason = 'DEAL_ALLOCATION_VOLUME_CONFLICT', '分配合计与成交量不一致，明细待核'
        elif assigned is None:
            code, reason = 'DEAL_ALLOCATION_PARTY_UNRESOLVED', '分配合计与成交量相符，账户归属待核'
        if code:
            issues.append({'message_id': mid, 'source': 'deal_terms', 'target_ref': deal['deal_id'],
                           'deal_id': deal['deal_id'], 'code': code, 'reason': reason})
        key = 'unassigned_account_allocations' if code else (
            'account_allocations' if assigned == 'our' else 'counterparty_account_allocations'
        )
        if fields.get(key) == grp_entries and (code or not fields.get('unassigned_account_allocations')):
            continue
        fields[key] = grp_entries
        changed = True
        if not code:
            resolved_any = True
            fields[assigned + '_account_raw'] = ' / '.join(names)
            fields['account_allocation_message_id'] = mid
    if not changed:
        return
    if resolved_any and not any(
        it.get('message_id') == mid and it.get('deal_id') == deal['deal_id']
        and it.get('code') in ('DEAL_ALLOCATION_VOLUME_CONFLICT', 'DEAL_ALLOCATION_PARTY_UNRESOLVED')
        for it in issues
    ):
        fields.pop('unassigned_account_allocations', None)
    if mid not in (deal.get('source_message_id'), deal.get('updated_message_id')):
        deal['version'] = int(deal.get('version') or 1) + 1
        deal['updated_message_id'] = mid
    state.setdefault('_deal_amend_allow', []).append(deal['deal_id'])
    if deal.get('source_message_id') != mid:
        _record_amendment(state, amendment_results, target_type='deal', entity=deal,
                          before_fields=before, after_fields=fields, attribution_level='L1_EXPLICIT_BOND',
                          raw_tokens={}, message_id=mid)
    if not any(t.get('deal_id') == deal['deal_id'] for t in deal_results):
        deal_results.append(copy.deepcopy(deal))
        message_items.append(copy.deepcopy(deal))


def _bond_name_core(name: str | None) -> str:
    return re.sub(r'^\d{2}|\s+|\([^()]*\)', '', str(name or ''))


def _parse_account_allocation(text: str, live_deals: list[dict]) -> dict | None:
    """解析成交后的账户分配句。返回 {bond_ref, items:[{account, volume_wan}], remainder_account}；不像分配句时返回 None。"""
    s = str(text or '').strip()
    if not s or len(s) > 120 or '\n' in s:
        return None
    if QUESTION_MARKER_RE.search(s) or CONDITIONAL_RE.search(s):
        return None
    if re.search(r'\d+\.\d+|(?<![A-Za-z])(?:bid|ofr|offer|done)(?![A-Za-z])|出给|成交|\d{6,9}', s, re.I):
        return None
    work = s
    remainder_account = None
    rem_m = _ALLOC_REMAINDER_RE.search(work)
    if rem_m:
        remainder_account = rem_m.group(1).strip()
        work = work[:rem_m.start()] + ' ' * (rem_m.end() - rem_m.start()) + work[rem_m.end():]
    hits = []
    for am in ACCOUNT_KEYWORDS_RE.finditer(work):
        if re.search(r'MTN|PPN|SCP|CP|CD|永续|二级', am.group(0), re.I):
            continue
        hits.append([am.start(), am.end()])
    if not hits and not remainder_account:
        return None
    # 句首券简称（如「辽能」「汇通」）：必须能对上一笔有效成交的券名
    bond_ref = None
    lead_end = hits[0][0] if hits else (rem_m.start() if rem_m else 0)
    lead_m = re.match(r'\s*([\u4e00-\u9fffA-Za-z0-9]{2,8}?)\s*$', work[:lead_end]) if lead_end else None
    if lead_m:
        cand = lead_m.group(1)
        for k in range(len(cand), 1, -1):
            frag = cand[:k]
            if any(frag in _bond_name_core((d.get('fields') or {}).get('bond_name')) for d in live_deals):
                bond_ref = frag
                lead_cut = lead_m.start(1) + k
                work = ' ' * lead_cut + work[lead_cut:]
                break
    # 账户名向左延伸到分隔符（「华能瑞诚18」的关键词命中在「瑞诚18」）
    for h in hits:
        a = h[0]
        while a > 0 and work[a - 1] not in _ALLOC_SEP_CHARS and re.match(r'[\u4e00-\u9fffA-Za-z]', work[a - 1]) and work[a - 1] not in '各放':
            a -= 1
        h[0] = a
    items: list[dict] = []
    clauses: list[tuple[int, int]] = []
    start = 0
    for idx, ch in enumerate(work + '，'):
        if ch in '，,；;。':
            clauses.append((start, idx))
            start = idx + 1
    for ca, cb in clauses:
        c_hits = [h for h in hits if ca <= h[0] < cb]
        if not c_hits:
            continue
        c_vols = [vm for vm in _ALLOC_VOLUME_RE.finditer(work, ca, cb)]
        each = '各' in work[ca:cb]
        for i, h in enumerate(c_hits):
            acc = work[h[0]:h[1]].strip()
            vol = None
            if each and len(c_vols) == 1:
                vol = parse_single_volume(c_vols[0].group(0))
            else:
                nxt = c_hits[i + 1][0] if i + 1 < len(c_hits) else cb
                own = [vm for vm in c_vols if h[1] <= vm.start() < nxt]
                if own:
                    vol = parse_single_volume(own[0].group(0))
            items.append({'account': acc, 'volume_wan': vol, 'remainder': False})
    has_vol = any(it['volume_wan'] is not None for it in items)
    if not (has_vol or remainder_account):
        return None
    if not items and not bond_ref and not remainder_account:
        return None
    return {'bond_ref': bond_ref, 'items': items, 'remainder_account': remainder_account}


def _deal_has_account(state: dict, deal: dict) -> bool:
    if (deal.get('fields') or {}).get('our_account_raw'):
        return True
    inq = _inquiry_by_id(state, deal.get('inquiry_id'))
    return bool(inq and (inq.get('fields') or {}).get('our_account_raw'))


def _distribute_allocations(deals: list[dict], items: list[dict]) -> dict[str, list[dict]]:
    """按顺序把账户分配项分到各张成交：单张合计不超过成交量，超出的部分顺延到下一张；只有一张或成交量未知时整体挂上。"""
    out: dict[str, list[dict]] = {d['deal_id']: [] for d in deals}
    if len(deals) <= 1:
        if deals:
            out[deals[0]['deal_id']] = [dict(it) for it in items]
        return out
    queue = [dict(it) for it in items]
    for idx, d in enumerate(deals):
        cap = (d.get('fields') or {}).get('volume_wan')
        last = idx == len(deals) - 1
        if cap is None:
            out[d['deal_id']].extend(queue)
            queue = []
            break
        cap = float(cap)
        while queue and (cap > 1e-6 or queue[0].get('volume_wan') is None):
            it = queue[0]
            v = it.get('volume_wan')
            if v is None:
                out[d['deal_id']].append(dict(it))
                queue.pop(0)
                continue
            take = min(float(v), cap)
            out[d['deal_id']].append({**it, 'volume_wan': take})
            cap -= take
            if float(v) - take <= 1e-6:
                queue.pop(0)
            else:
                it['volume_wan'] = float(v) - take
        if last and queue:
            # 分配量超过成交合计：不再堆到成交上，只保留在询价的全量明细里
            queue = []
    return out


def _consume_post_deal_allocation(
    state: dict,
    message: dict,
    text: str,
    *,
    amendment_results: list[dict],
    current_items: list[dict],
    intents: list[str],
    attribution_records: list[tuple[str, str]],
    target_inquiry_ids: list[str],
    rep: '_ReportCtx | None' = None,
    issues: list[dict] | None = None,
) -> bool:
    """S7：把成交后的账户分配句写到对应成交与询价的 our_account_raw / account_allocations。处理了就返回 True。"""
    live = [d for d in _implicit_amend_candidates(state, message, text) if d.get('deal_id')]
    if not live:
        return False
    parsed = _parse_account_allocation(text, live)
    if parsed is None:
        return False
    mid = message['message_id']
    if parsed['bond_ref']:
        same_bond = [d for d in live if parsed['bond_ref'] in _bond_name_core((d.get('fields') or {}).get('bond_name'))]
        latest_src = same_bond[-1].get('source_message_id') if same_bond else None
        targets = [d for d in same_bond if d.get('source_message_id') == latest_src]
    else:
        # 没点券：只认刚结案（近 4 轮内）且唯一的那笔成交，避免把未成交询价的户名写到旧成交上
        recent = int(state.get('turn_seq', 0)) - int(state.get('last_closed_turn_seq') or -99) <= 4
        open_inqs = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
        latest_src = live[-1].get('source_message_id')
        batch = [d for d in live if d.get('source_message_id') == latest_src]
        # 旁边还有未结案询价且没点名时不抢已成交的券（AGENTS 成交门闩口径）
        targets = batch if (len(batch) == 1 and recent and not open_inqs) else []
    if not targets:
        return False
    items = [dict(it) for it in parsed['items']]
    rem_acc = parsed['remainder_account']
    target_total = sum(float((d.get('fields') or {}).get('volume_wan') or 0.0) for d in targets)
    explicit_sum = sum(float(it['volume_wan'] or 0.0) for it in items)
    if target_total and explicit_sum > target_total + 1e-6:
        if issues is not None:
            issues.append({'message_id': mid, 'code': 'DEAL_ALLOCATION_VOLUME_CONFLICT',
                           'reason': '产品分配量超过可分配成交量，保留原分配待核'})
        attribution_records.append(('UNRESOLVED', '产品分配量超过已成交量'))
        return True
    others: list[dict] = []
    if rem_acc:
        if target_total - explicit_sum > 1e-6:
            items.append({'account': rem_acc, 'volume_wan': target_total - explicit_sum, 'remainder': True})
        else:
            batch_srcs = {d.get('source_message_id') for d in targets}
            target_ids = {d.get('deal_id') for d in targets}
            others = [
                d for d in live
                if d.get('source_message_id') in batch_srcs and d.get('deal_id') not in target_ids and not _deal_has_account(state, d)
            ]
    if not items and not others:
        return False

    def _apply(deal: dict, allocs: list[dict], inq_allocs: list[dict] | None = None) -> None:
        if not allocs:
            return
        inq_allocs = allocs if inq_allocs is None else inq_allocs
        accounts = list(dict.fromkeys(a['account'] for a in allocs if a.get('account')))
        inq_accounts = list(dict.fromkeys(a['account'] for a in inq_allocs if a.get('account')))
        df = deal.setdefault('fields', {})
        if df.get('account_allocations') == allocs and df.get('our_account_raw') == ' / '.join(accounts):
            _link_message_entity(state, mid, deal['deal_id'])
            return
        before_deal = copy.deepcopy(df)
        df['account_allocations'] = copy.deepcopy(allocs)
        df['our_account_raw'] = ' / '.join(accounts) if accounts else df.get('our_account_raw')
        df['account_allocation_message_id'] = mid
        deal['version'] = int(deal.get('version') or 1) + 1
        deal['updated_message_id'] = mid
        state.setdefault('_deal_amend_allow', []).append(deal['deal_id'])
        _record_amendment(
            state, amendment_results, target_type='deal', entity=deal,
            before_fields=before_deal, after_fields=df, attribution_level='L5_TEMPORAL_FOCUS',
            raw_tokens={'our_account_raw': (df.get('our_account_raw'), None)}, message_id=mid,
        )
        state.setdefault('_deal_supplements_turn', []).append(deal['deal_id'])
        current_items.append(copy.deepcopy(deal))
        _link_message_entity(state, mid, deal['deal_id'])
        inq = _inquiry_by_id(state, deal.get('inquiry_id'))
        if inq is not None:
            before_f = copy.deepcopy(inq['fields'])
            inq['fields']['account_allocations'] = copy.deepcopy(inq_allocs)
            if inq_accounts:
                inq['fields']['our_account_raw'] = ' / '.join(inq_accounts)
            if inq['fields'] != before_f:
                inq['version'] += 1
                inq['updated_message_id'] = mid
                if mid not in inq['source_message_ids']:
                    inq['source_message_ids'].append(mid)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=inq,
                    before_fields=before_f,
                    after_fields=inq['fields'],
                    attribution_level='L5_TEMPORAL_FOCUS',
                    raw_tokens={'our_account_raw': (inq['fields'].get('our_account_raw'), None)},
                    message_id=mid,
                )
                current_items.append(copy.deepcopy(inq))
            target_inquiry_ids.append(inq['inquiry_id'])
            _link_message_entity(state, mid, inq['inquiry_id'])

    if items:
        # 多张同券成交单：按顺序把分配项灌进各张成交，单张合计不超过该张成交量（r149：两张 5000 → 一单一户）。
        # 询价上记全量分配明细（同一询价可能对应多张成交）。
        per_deal = _distribute_allocations(targets, items)
        for d in targets:
            for_inquiry = [part for leg in targets if leg.get('inquiry_id') == d.get('inquiry_id')
                           for part in per_deal.get(leg['deal_id'], ())]
            _apply(d, per_deal.get(d['deal_id']) or [], for_inquiry)
    for d in others:
        _apply(d, [{'account': rem_acc, 'volume_wan': (d.get('fields') or {}).get('volume_wan'), 'remainder': True}])
    if rep is not None:
        seg_rec = rep.open_line(text)
        seg_rec.speech_act = 'SUPPLEMENT_ONLY'
        seg_rec.written_fields.extend(['our_account_raw', 'account_allocations'])
        seg_rec.target_refs.extend([d['deal_id'] for d in [*targets, *others]])
        rep.close_line('RESOLVED')
    if 'SUPPLEMENT' not in intents:
        intents.append('SUPPLEMENT')
    bond_lbl = parsed['bond_ref'] or ((targets[0].get('fields') or {}).get('bond_name') or '')
    attribution_records.append((
        'L5_TEMPORAL_FOCUS',
        f"成交后账户分配：{bond_lbl} → {len(targets)} 笔成交"
        + (f"，剩余放 {rem_acc}（{len(others)} 笔同批成交）" if others else '')
        + "；只写本方户名与分配明细，不改成交价量方向",
    ))
    return True


def _accept_counter_terms(inq: dict, newly_created_from_quote: bool) -> None:
    """本方接受对手条件。单笔与批量共用价型和最新报量归属规则。"""
    f = inq['fields']
    chosen = (f.get('counter_market_prices') or {}).get(
        'ofr' if f.get('our_direction') == 'bid' else 'bid', {}
    )
    if (
        not any(f.get('counter_' + key) is not None for key in _OFFER_PRICE_KEYS)
        and chosen.get('kind') in ('N', 'F')
        and chosen.get('value') is not None
        and f.get('counter_market_quote_id') in (inq.get('related_quote_ids') or ())
    ):
        net = chosen['kind'] == 'N'
        f.update(
            counter_net_price=chosen['value'] if net else None,
            counter_full_price=None if net else chosen['value'],
            counter_price_form='净价' if net else '全价',
        )
    if (not _align_accepted_price(f, from_counter=True)
            and f.get('counter_volume_wan') is not None and inq.get('last_proposer') == 'counter'):
        # 我方先问价（如 "这个22还有量吗"），对方回有量（如 "有7000"），我方拍板 "给我吧" => 对手方价格同步确认
        _align_accepted_price(f, from_counter=False)
    if f.get('counter_volume_wan') is not None and (
        newly_created_from_quote
        or f.get('volume_wan') is None
        or inq.get('last_vol_proposer') == 'counter'
    ):
        f['volume_wan'] = f['counter_volume_wan']
        f['remaining_volume_wan'] = max(
            0.0, (f['volume_wan'] or 0.0) - (f.get('filled_volume_wan') or 0.0)
        )
        inq['last_vol_proposer'] = 'our'
    inq['last_proposer'] = 'our'


def _quote_turn(q: dict) -> int:
    return int(q.get('updated_turn_seq') or q.get('turn_seq_created') or 0)


def _mentioned_group(state, message, count) -> list[dict] | None:
    """无相关转发时返回 None。有转发但无法唯一承接时返回空列表，禁止回退旧行情。"""
    recent = _recent_bond_sources(state, message)
    sources = state['sources']
    if not recent or not (sources.get(recent[-1]) or {}).get('bond_info_only'):
        return None
    picked = []
    for mid in reversed(recent):
        src = sources.get(mid) or {}
        if not src.get('bond_info_only'):
            break
        if not _same_recent_dialog(src, message, allow_undated=True):
            break
        rows = _complete_mention_rows(src)
        if not rows:
            return []
        picked.extend(_mentioned_order(mid, r) for r in reversed(rows))
        if count and len(picked) >= count:
            break
    if len(picked) < (count or 2) or (count and len(picked) != count):
        return []
    codes = [_bond_key(t['fields'].get('bond_code'), t['fields'].get('bond_name')) for t in picked]
    if 'UNKNOWN' in codes or len(set(codes)) != len(picked):
        return []
    return picked[::-1]


def _batch_take_targets(state: dict, message: dict, text: str, refs: set[str], referenced: bool) -> list[dict]:
    """先按引用限域。无引用时只接近期未结案报价，保留同条多档。"""
    cutoff = int(state.get('last_closed_turn_seq') or 0)
    closed = _closed_quote_ids(state)
    now = _message_epoch_hours(message.get('message_time'))
    counted = re.search(r'([两俩一二三四五六七八九十]|[1-9]\d?)\s*(?:只|个|笔|单|张)', text)
    count = _collective_count(counted[1]) if counted else (2 if '俩' in text else None)
    live = [q for q in state['quotes'] if q.get('status') == 'active' and q['quote_id'] not in closed]
    if referenced:
        live = [q for q in live if q['quote_id'] in refs]
        if any(q['quote_id'] in refs and q not in live for q in state['quotes']):
            return []
        if live:
            return live if count is None or len(live) == count else []
    else:
        # 老会话可能只有来源时间。沿用现券询价的时效，不用多日前未撤的行情凑数。
        def fresh(q):
            seen = q.get('updated_epoch_hours')
            if seen is None:
                src = state.get('sources', {}).get(q.get('updated_message_id') or q.get('source_message_id'), {})
                seen = _message_epoch_hours(src.get('message_time'))
            return _quote_turn(q) > cutoff and (now is None or seen is None or now - seen <= _SPOT_IDLE_HOURS)

        live = [q for q in live if fresh(q)]
    if not referenced:
        group = _mentioned_group(state, message, count)
        if group is not None:
            return group
        # 先承接一组指定券，再收到增补报价。第二次“都收”要保留同一组询价，
        # 不能把对方刷新盘口的时间当成我方下指令的顺序。
        prior_ids = set(state.get('recent_batch_inquiry_ids') or ())
        pending = [i for i in state['inquiries'] if i['inquiry_id'] in prior_ids
                   and int(i.get('bond_info_order_turn') or 0) > cutoff
                   and i.get('status') == 'matched' and not _is_focus_closed(state, i)
                   and i['fields'].get('our_direction') == 'bid']
        if (count is None and len(pending) == len(prior_ids) and len(pending) > 1
                and any(_quote_turn(q) > pending[-1]['bond_info_order_turn'] for q in live)):
            keys = {_bond_key(i['fields'].get('bond_code'), i['fields'].get('bond_name')) for i in pending}
            live = [q for q in live if _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name')) not in keys]
            live.extend(pending)
    if not live:
        # 已有的直接议价不一定有行情编号。仅在整组都是明确、完整的对手卖出提议时复用。
        open_orders = [
            i for i in state['inquiries']
            if not _is_focus_closed(state, i) and (not referenced or _lot_is_referenced(i, refs))
        ]
        if (count and len(open_orders) != count) or (not referenced and len(open_orders) < 2):
            return []
        for i in open_orders:
            f = i['fields']
            if (i.get('last_proposer') != 'counter' or i.get('has_pending_ask') or f.get('our_direction') != 'bid'
                    or f.get('counter_yield_pct') is None or not f.get('counter_volume_wan')):
                return []
        return open_orders
    def order_turn(item):
        return item.get('bond_info_order_turn') or _quote_turn(item)

    live.sort(key=order_turn)
    recent = set(state.get('recent_batch_quote_ids') or [])
    cached = [q for q in live if q.get('quote_id') in recent]
    if cached:
        newer = [q for q in live if order_turn(q) > order_turn(cached[-1])]
        if not newer and (count is None or len(cached) == count):
            return cached
        if len(newer) >= (count or 2):
            live = newer
    # 分条发送的新行情同样可以形成一批。更早的同券报价不能挤掉本轮的独立档位。
    turns = {}
    picked = []
    for q in reversed(live):
        key = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
        turn = order_turn(q)
        if key != 'UNKNOWN' and turns.setdefault(key, turn) != turn:
            continue
        picked.append(q)
        if len(picked) == (count or 5):
            break
    return list(reversed(picked)) if len(picked) >= (count or 2) else []


def _take_quote_group(state, targets, message, direction, current_items, target_inquiry_ids, target_quote_ids, issues):
    """明确批量承接和紧随方向补充的拍板共用同一条路径。只保留实际承接的询价。"""
    # 整组先核对承接侧。明示我方买入时绝不能用对手的买价补空卖价。
    side = 'ofr' if direction == 'bid' else 'bid'
    closed = _closed_quote_ids(state)
    targets = list(targets)
    for pos, item in enumerate(targets):
        if item.get('inquiry_id'):
            if (_is_focus_closed(state, item) or not _inquiry_on_message_day(state, item, message)
                    or item['fields'].get('our_direction') != direction
                    or item['fields'].get('our_direction_source') == 'default_bid'):
                return False
        elif not item.get('mention_source'):
            fields = item['fields']
            src = state['sources'].get(item.get('updated_message_id') or item.get('source_message_id')) or {}
            if (item.get('message_direction') != 'received' or item.get('status') != 'active'
                    or item.get('quote_id') in closed or (src.get('message_time') and _business_date(src) != _business_date(message))
                    or _blocked_price_leg(item, side, issues)):
                return False
            linked = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)
                      and item['quote_id'] in (i.get('related_quote_ids') or ())]
            if len(linked) > 1:
                return False
            if (fields.get(side + '_yield_pct') is None
                    and not (fields.get('market_prices') or {}).get(side, {}).get('value')):
                # 双边盘口可以在一侧复述本方的价格，另一侧只回数量。
                # 仅核实到同一询价的原价与对手量时沿用该笔，不从对侧借价。
                prior = linked[0] if linked else {}
                f = prior.get('fields') or {}
                if (fields.get('side_source') != 'structure' or not fields.get(side + '_volume_wan')
                        or not prior.get('our_participated') or prior.get('has_pending_ask')
                        or f.get('our_direction') != direction or f.get('our_direction_source') == 'default_bid'
                        or f.get('counter_market_quote_id') != item['quote_id']
                        or f.get('counter_market_source_message_id') != item.get('updated_message_id')
                        or not _num_close(f.get('yield_pct'), fields.get(direction + '_yield_pct'))
                        or not _num_close(f.get('counter_volume_wan'), fields.get(side + '_volume_wan'))
                        or any(f.get('counter_' + k) is not None for k in _OFFER_PRICE_KEYS)):
                    return False
                targets[pos] = prior
            elif fields.get('quote_side') in ('bid', 'ofr') and fields['quote_side'] != side:
                return False
    accepted = []
    for item in targets:
        if item.get('inquiry_id'):
            inquiry = item
            if not inquiry.get('bond_info_order_turn'):
                _accept_counter_terms(inquiry, False)
            inquiry['version'] += 1
            inquiry['updated_message_id'] = message['message_id']
            inquiry['updated_turn_seq'] = state['turn_seq']
            inquiry['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time'))
            inquiry['source_message_ids'].append(message['message_id'])
            _enrich_inquiry_bid_ofr_highlight(inquiry)
            _set_focus(state, inquiry['inquiry_id'])
            _link_message_entity(state, message['message_id'], inquiry['inquiry_id'])
        else:
            inquiry = _open_or_update_inquiry_from_sent_quote(
                state, item, message, current_items,
                preferred_direction=direction, append_to_current=False, allow_multi_lot=True,
            )
            if inquiry is None:
                continue
            if item.get('quote_id'):
                target_quote_ids.append(item['quote_id'])
        inquiry['status'] = 'matched'
        inquiry['last_proposer'] = 'our'
        current_items.append(copy.deepcopy(inquiry))
        accepted.append(inquiry['inquiry_id'])
    state['recent_batch_inquiry_ids'] = list(dict.fromkeys(accepted))
    state['recent_directed_quote_ids'] = []
    target_inquiry_ids.extend(state['recent_batch_inquiry_ids'])
    return bool(accepted)


_COLLECTIVE_SCOPE_RE = re.compile(
    r'^(?:老板|老师|麻烦|请|帮忙|帮我|把|将|[\s,，:：])*'
    r'(?:刚刚|刚才|上面|以上|前面)?(?:这|那)?'
    r'(?:(?P<count>两|俩|[一二三四五六七八九十]|[1-9]\d?|几)?(?:笔|单|张|只|个|些|批))?'
    r'(?P<kind>成交单?|询价单?)?(?:的)?'
    r'(?P<field>(?:我方|本方|对方|对手方?|买入?方|卖出?方)?(?:产品户?|账户|户名|清算|交割|结算|数量|量|面值|金额))?'
    r'(?:也)?(?:全都|全部都?|都|全(?!价|称)|均|所有(?:交易|单子)?|all(?=done|tkn|taken|gvn|given|[^a-z]|$))'
    r'(?:也)?(?:一起)?[\s,，:：]*', re.I,
)
_COLLECTIVE_DONE_RE = re.compile(r'^(?:确认)?(?:done|成交了?|成了)(?:吧|哈|啦)?$', re.I)
_COLLECTIVE_TAKE_RE = re.compile(r'^(?:(?:可以)?(?:收|要|拿|点|给我|给你|tkn|taken|gvn|given))(?:一下|了|吧|哈)?$', re.I)
_COLLECTIVE_CANCEL_RE = re.compile(
    r'^(?:不要|不做|不出|不收|撤单?|撤销|撤掉|撤回|取消|作废|算)了?(?:吧|哈|啦|哦)?$')
# 局部例外：“除(了/开/去/掉)...外/以外/之外”、其余/剩下/其他叠加动作、或“其中 N 笔”。范围不能唯一拆出，整句拦停。
_COLLECTIVE_LEAD_ACK_RE = re.compile(
    r'^(?:(?:好的?|好滴|好嘞|好吧|可以|行(?:的|吧)?|没问题|ok+|嗯+|收到)[,，\s]*)+',
    re.I,
)
_COLLECTIVE_PARTIAL_RE = re.compile(
    r'(?:(?:除了|除开|除去|除掉)(?!此).*?(?:都|全|均|所有|all|以外|之外|外|[两俩几一二三四五六七八九十\d](?:笔|单|张|只|个))'
    r'|除(?!非|了|开|去|掉|此)[^\n，,；;。]{1,40}?(?:以外|之外|外)'
    r'|(?:都|全|均|所有|all|[两俩几一二三四五六七八九十\d](?:笔|单|张|只|个)).*?(?:除了|除开|除去|除掉)(?!此)'
    r'|(?:以外|之外)[^\n]{0,20}(?:都|全|均|所有|all|成交|done|改|换|撤|取消|不要|作废|清算|交割|结算|明天|今天|明日|今日|收|要|拿|点|给你|给我|tkn|taken|gvn|given)'
    r'|(?:其余|剩下(?:的)?|其他(?:的|几笔|两笔|三笔|几只|两只|三只)?(?!(?:机构|人|家|方面|银行|券商|基金|市场|渠道)))'
    r'(?!\s*(?:全部?|全都?|都)?\s*放)'
    r'\s*[,，]?\s*(?:全部?|全都?|都|均|所有|all)?\s*(?:成交|done|改|换|撤|取消|不要|作废|清算|交割|结算|明天|今天|明日|今日|行权|到期|收|要|拿|点|给你|给我|tkn|taken|gvn|given)'
    r'|其中(?:有)?[一二两三四五六七八九十1-9]\d?(?:笔|单|张|只|个))', re.I)
_COLLECTIVE_ACTION_RE = re.compile(
    r'成交|done|改|换|撤|取消|不要|作废|清算|交割|结算|明天|今天|明日|今日|行权|到期|量|产品|户|收|要|拿|点|给你|给我'
    r'|tkn|taken|gvn|given', re.I)
_COLLECTIVE_QTY_RE = re.compile(
    r'^(?:各|每笔)?(?:(?:成交)?(?:数量|量|面值|金额)?(?:修改|更正|调整|变更|改)(?:成交)?(?:数量|量|面值|金额)?)'
    r'(?:为|成|至|到)?(\d+(?:\.\d+)?(?:kw?|ed?|w|千万|亿元?|万元?)?)$', re.I,
)


def _collective_count(count):
    if not count or count == '几':
        return None
    if count.isdecimal():
        return int(count)
    digits = '零一二三四五六七八九'
    count = count.replace('两','二').replace('俩','二')
    if len(count)==1 and count in digits:
        return digits.index(count)
    if re.fullmatch(r'[一二三四五六七八九]?十[一二三四五六七八九]?', count):
        tens, _, units = count.partition('十')
        return 10 * digits.index(tens or '一') + digits.index(units or '零')
    return None


def _turn_matches_name(obj, name):
    """标的先于数值。两字简称只在明确选择、排除的局部范围内展开。"""
    f = obj['fields']
    if re.fullmatch(r'\d{6,9}(?:\.[a-z]{2})?', name, re.I):
        code, market = split_code_market(name.upper())
        return str(f.get('bond_code') or '').split('.')[0] == code and (
            '.' not in name or not f.get('market') or f['market'] == market)
    code = str(f.get('bond_code') or '').split('.')[0]
    if code and f.get('market') and f.get('bond_name'):
        full = code+'.'+str(f['market'])
        normalized = re.sub(r'[\s()（）]', '', name).upper()
        if normalized in ((full+f['bond_name']).upper(),(f['bond_name']+full).upper()):
            return True
    if len(name) < 2 or name in GENERIC_BOND_STEMS:
        return False
    bond = f.get('bond_name') or ''
    if name.upper() in {v.upper() for v in _build_bond_aliases(bond, f.get('bond_code'), f.get('market'))}:
        return True
    # 银行简称仅用于同一银行资本工具，不能扩散到含“招商”的券商或其他发行人。
    bank = BANK_SHORT_ALIASES.get(name)
    return bool(bank and bank.endswith('银行') and re.match(
        r'^(?:\d{2})?(?:中国)?' + re.escape(bank[:-2]) + r'(?:银行)?(?:永续|二级资本|二级债)', bond))


def _spot_reference_failure(state, message, reference, text):
    """不同来源的强证据必须相容；不能在后续分支按新价量重新选一笔。"""
    error = conversation_reference_issue(message)
    if error:
        return error
    if reference.get('diverged'):
        return 'REPLY_SNAPSHOT_DIVERGED'
    mid, explicit = reference.get('ref_message_id'), message.get('target_quote_id')
    ids = set(reference.get('linked_ids') or ())
    facts = dict(state['sources'].get(mid) or {})
    current_time = _message_epoch_hours(message.get('message_time'))
    source_time = _message_epoch_hours(facts.get('message_time'))
    for key in ('reply_snapshot','reply_context','reply_reference'):
        ref = message.get(key)
        if not isinstance(ref,dict):
            continue
        nested = ref.get('target_quote_id')
        if nested is not None:
            if not isinstance(nested,str) or not nested.strip() or (explicit and explicit!=nested):
                return 'REFERENCE_TARGET_CONFLICT'
            explicit = nested
        ordinal = ref.get('target_ordinal')
        if ordinal is not None:
            if type(ordinal)!=int or not 1<=ordinal<=len(ids):
                return 'REFERENCE_TARGET_CONFLICT'
            position = reference['linked_ids'][ordinal-1]
            if explicit and explicit!=position:
                return 'REFERENCE_TARGET_CONFLICT'
            explicit = position
        if (ref.get('source_text_complete') is False or ref.get('withdrawn')
                or str(ref.get('status') or '').strip().lower() in (
                    'ambiguous','invalid','unresolved','withdrawn','missing','deleted',
                    'cancelled','canceled','expired','superseded','revoked')):
            return 'REFERENCE_UNRESOLVED'
        if ref.get('message_time'):
            ts = _message_epoch_hours(ref['message_time'])
            if ts is None or (current_time is not None and ts>current_time):
                return 'REFERENCE_NOT_PRIOR'
            if source_time is not None and abs(ts-source_time)>1e-7:
                return 'REFERENCE_TARGET_CONFLICT'
            source_time=ts
        for field in ('message_direction','sender_id','counterparty_id'):
            v = ref.get(field)
            if v and facts.get(field) and str(v)!=str(facts[field]):
                return 'REFERENCE_TARGET_CONFLICT'
            if v:
                facts[field]=v
        for field in ('raw_text','text'):
            value = ref.get(field)
            if not isinstance(value,str) or not value.strip():
                continue
            first = facts.get('raw_text') or ''
            a,b = _norm_compare_text(first),_norm_compare_text(value)
            if a and a!=b and not (len(first)>=100 and b.startswith(a)):
                return 'REPLY_SNAPSHOT_DIVERGED'
            facts['raw_text']=value
    if source_time is not None and current_time is not None and source_time>current_time:
        return 'REFERENCE_NOT_PRIOR'
    if mid and explicit and explicit not in ids:
        matched = any(explicit == i.get('business_quote_id') and i.get('inquiry_id') in ids
                      for i in state['inquiries'])
        if not matched:
            return 'REFERENCE_TARGET_CONFLICT'
    if not (mid or explicit):
        return None
    source = state['sources'].get(mid) or {}
    if source.get('withdrawn') or source.get('invalid_terms'):
        return 'REFERENCE_TARGET_CONFLICT'
    if explicit:
        ids = {explicit}
    if any(d['deal_id'] in ids and d.get('status') in ('cancelled','withdrawn')
           for d in state.get('deals',())):
        return 'REFERENCE_TARGET_CONFLICT'
    if any(i['inquiry_id'] in ids and i.get('last_trade_withdrawn') for i in state['inquiries']):
        return 'REFERENCE_TARGET_CONFLICT'
    if ids and not re.search('另起|另报|继续|再来|再出|新开|补充简称|改券',text):
        anchors,_ = _match_explicit_bonds_in_text(state, text)
        linked = [o for key in ('quotes','inquiries','deals') for o in state[key] if _lot_is_referenced(o,ids)]
        # 已经有明确引用也要核对口头简称。不能把另一券的修改静默应用到被引券。
        named = re.match(r'^(?:把|将|请|麻烦)?([\u4e00-\u9fff]{2,6}?)(?:那笔|这笔|那只|这只|的)?'
                         r'(?=(?:价格?|量|数量|收益率|成交)?(?:改|更正|调整|取消|撤))',text)
        if named and named[1] in BANK_SHORT_ALIASES and linked and not any(
                _turn_matches_name(o,named[1]) for o in linked):
            return 'REFERENCE_TARGET_CONFLICT'
        if anchors and linked and any(not any(_matches_anchor(o, a) for o in linked) for a in anchors):
            return 'AMBIGUOUS_CANCEL_TARGET' if '撤' in text else 'REFERENCE_TARGET_CONFLICT'
    if reference.get('readonly_recovered') and re.search(r'改|修改|更改|更正|调整|变更|撤|取消|作废|换户', text or ''):
        return 'REFERENCE_TARGET_CONFLICT'
    if explicit and not message.get('target_quote_id'):
        reference['selected_target']=explicit
    return None


_EDIT_ORDINAL = re.compile(r'第([一二三四五六七八九十两]|\d{1,2})(?:笔|条|单|只|张)')


def _spot_edit_scope(state, message, reference, plan):
    refs = _lot_reference_ids(message,reference)
    quoted = bool(reference.get('has_reference') or message.get('target_quote_id'))
    focus = state.get('conversation_focus') or {}
    kind = plan.get('kind')
    clauses = plan['clauses']
    ordinal = (any(_EDIT_ORDINAL.fullmatch(c['name']) for c in clauses)
               or any(_EDIT_ORDINAL.fullmatch(v) for v in plan['exclude']))
    listed = bool(ordinal or plan['exclude'] or any(c.get('all') for c in clauses))
    named = any(c['name'] for c in clauses)
    if quoted:
        deals = _reply_deals(state,message)
        if deals:
            # 同一消息既有成交又有另一券询价，不能只取第一类目标。
            other = [o for o in state['inquiries'] if o['inquiry_id'] in refs
                     and not any(d.get('inquiry_id') == o['inquiry_id'] for d in deals)]
            if other and not kind and not named:
                return None, []
            if kind != 'inquiry' and not (other and named and all(
                    any(_turn_matches_name(o,c['name']) for o in other) for c in clauses)):
                return 'deal', deals
        if kind == 'deal' or not refs:
            return None, []
        linked = [o for o in state['inquiries'] if _lot_is_referenced(o,refs)]
        # 明确引用父询价不能在跨日或已撤销后绕回在谈态。
        if any(not _inquiry_on_message_day(state,o,message) or _is_focus_closed(state,o) for o in linked):
            return None,[]
        return 'inquiry', linked
    if kind and focus.get('stage') and kind != focus.get('stage') and (not named or listed):
        return None,[]
    stage = kind or focus.get('stage')
    if stage not in ('deal','inquiry'):
        return stage,[]
    if ordinal and len(focus.get('group_ids') or ()) < 2:
        # 相邻单笔可按明确券名或整体指令筛选，时间顺序不提供“第几笔”的原组序号。
        return None,[]
    if (not named or listed) and (stage=='deal' or listed) and not (
            state.get('sources',{}).get(focus.get('message_id'))or{}).get('scoped_change'):
        earlier, rows = _collective_targets(state,message,reference)
        if earlier == ('deal' if stage=='deal' else 'order') and len(rows)>1:
            return stage,rows
    ids = focus.get('group_ids') if listed or named else focus.get('ids')
    if stage == 'deal':
        pool = [v for v in _live_deals(state) if _deal_on_message_day(state,v,message)]
    else:
        pool = [v for v in _active_inquiries(state) if not _is_focus_closed(state,v)
                and _inquiry_on_message_day(state,v,message)]
    if not focus and not listed:
        return stage,pool
    if named and not listed:
        # 非整组选单先按明确标的查询当日同类对象，而不是焦点中的最后一只。
        return stage,pool
    registry = {v[stage+'_id']:v for v in pool}
    if not ids or any(i not in registry for i in ids):
        return None,[]
    return stage,[registry[i] for i in ids]


def _spot_edit_values(state, message, plan, stage, pool):
    """以同一前态计算所有操作。排除未命中、多解、原量缺失或越界均不写入。"""
    key = stage + '_id'
    def choose(name):
        if not name:
            return pool
        ordinal = _EDIT_ORDINAL.fullmatch(name)
        if not ordinal:
            return [v for v in pool if _turn_matches_name(v,name)]
        number = _collective_count(ordinal[1])
        return pool[number-1:number] if number and 0<number<=len(pool) else []
    excluded = set()
    for pos,name in enumerate(plan['exclude']):
        hits = [v[key] for v in choose(name)]
        if len(hits)!=1:
            return []
        excluded.update(hits)
        plan['protected'][pos].extend([hits,'keep'])
    ops = {}
    for c in plan['clauses']:
        if c.get('count') and _collective_count(c['count']) != len(pool):
            return []
        matches = choose(c['name'])
        selected = [o for o in matches if o[key] not in excluded]
        if not selected or (len(selected)!=1 and not c.get('all')):
            return []
        c['target_ids'] = [o[key] for o in selected]
        for row in selected:
            if c['field']=='cancel':
                return [(row,{'cancel':True})] if len(selected)==1 else []
            props = ops.setdefault(row[key], (row,{}))[1]
            field, value = c['field'], c['value']
            if field=='volume_wan':
                if stage=='inquiry' and message.get('message_direction')=='received':
                    field = 'counter_volume_wan'
                if c['delta']:
                    original = row['fields'].get(field)
                    if original is None:
                        return []
                    value = float(Decimal(str(original))+c['delta']*Decimal(str(value)))
                if value <= 0:
                    return []
                if stage=='deal':
                    if not _valid_trade_size(value):
                        return []
                    if len(pool)>1 and any(len(row['fields'].get(k) or ())>1 for k in ('account_allocations','counterparty_account_allocations')):
                        return []
                elif field=='volume_wan' and (row['fields'].get('filled_volume_wan')or 0)>value:
                    return []
                if len(c['parts'])>1 and not c['delta']:
                    props['volume_parts_wan']=c['parts']
            elif not resolve_delivery_date(value,message.get('message_time')):
                return []
            if field in props and props[field]!=value:
                return []
            props[field]=value
    return list(ops.values())


def _extra_supply_plan(state, message, reference, text):
    """同一对手紧接单档实盘再给量。只在原盘仍未被承接时累加。"""
    if (message.get('message_direction')!='received' or not message.get('sender_id')
            or reference.get('has_reference') or message.get('target_quote_id')
            or not re.match(r'^(?:还有|另有|再有|追加)',text)):
        return None
    match = re.fullmatch(rf'(?:还有|另有|再有|追加)\s*({_SPOT_SIZE_ITEM})[了哈呀~～。!！\s]*',text,re.I)
    ids = state.get('seen_message_ids') or []
    focus = state.get('conversation_focus') or {}
    if not match or len(ids)<2 or focus.get('stage')!='inquiry' or len(focus.get('ids') or ())!=1:
        return None
    mid = ids[-2]
    src = state['sources'].get(mid) or {}
    order = _inquiry_by_id(state,focus['ids'][0])
    if (not order or order.get('updated_message_id')!=mid or src.get('withdrawn') or src.get('invalid_terms')
            or src.get('message_direction')!='received' or src.get('sender_id')!=message['sender_id']
            or _business_date(src)!=_business_date(message) or order.get('our_participated') or order.get('created_by_our')
            or order.get('last_proposer')!='counter' or order.get('last_vol_proposer')!='counter'
            or order.get('status')!='negotiating' or order.get('has_pending_ask') or order.get('limited_size_offer')):
        return None
    f = order['fields']
    original, extra = f.get('counter_volume_wan'), parse_single_volume(match[1])
    if (not original or not extra or f.get('filled_volume_wan') or f.get('volume_wan') or f.get('yield_pct')
            or not _num_close(f.get('counter_yield_pct'),order.get('firm_counter_yield_pct'))):
        return None
    qid = f.get('counter_market_quote_id')
    if qid:
        side = f.get('counter_market_quote_side')
        if (side not in ('bid','ofr') or f.get('counter_market_source_message_id')!=mid
                or not _num_close(original,f.get('counter_market_'+side+'_volume_wan'))
                or not _num_close(f.get('counter_yield_pct'),f.get('counter_market_'+side+'_yield_pct'))):
            return None
    parts = f.get('counter_volume_parts_wan') or [original]
    total = float(Decimal(str(original))+Decimal(str(extra)))
    return dict(kind='quote' if qid else 'inquiry', source_quote=qid, exclude=[],
                clauses=[dict(name='', start=0, end=len(text), field='volume_wan', value=total, delta=0,
                              parts=[*parts,extra])])


def _edit_market_order(state, message, reference, text, program, quotes, quote_targets, changes):
    """只有原挂盘方可在报价阶段更改活跃原档，沿用行情编号与报价侧。"""
    focus = state.get('conversation_focus') or {}
    restricted = _lot_reference_ids(message,reference)
    implicit = not reference.get('has_reference') and not message.get('target_quote_id')
    if implicit:
        derived_quote = (program or {}).get('source_quote')
        if not derived_quote and focus.get('stage')!='quote':
            return None
        restricted = {derived_quote} if derived_quote else set(focus.get('ids') or ())
    elif (any(_lot_is_referenced(i,restricted) for i in state['inquiries'])
          and (program or {}).get('kind')!='quote' and not text.lstrip().startswith('报价')):
        return None
    per_price = re.fullmatch(
        r'\s*(?:(?:报价|成交价格?|价|价格|收益率)\s*(?:改|修改|更改|调|调整|变更|更正)(?:一下|下)?(?:成|为|到|至)?'
        r'|(?:改|修改|更改|调|调整|变更|更正)(?:一下|下)?(?:报价|价格?|收益率)(?:成|为|到|至)?)\s*(\d{1,2}\.\d+)%?[。!！]?\s*',
        text,
    )
    if not per_price and (not program or not program.get('clauses') or program.get('blocked')):
        return None
    if program and (program.get('kind') not in ('','quote') or program.get('exclude')
                    or len(program['clauses'])!=1 or program['clauses'][0].get('all')):
        return None
    clause = (program['clauses'][0] if program else {})
    if not per_price and clause.get('field')!='volume_wan':
        return None
    candidates = [q for q in state['quotes'] if q['quote_id'] in restricted and
                  (not clause.get('name') or _turn_matches_name(q,clause['name']))]
    if len(candidates)!=1:
        return False if implicit or program and program.get('kind')=='quote' else None
    quote = candidates[0]
    fields = quote['fields']
    side = fields.get('quote_side')
    if (quote.get('status')!='active' or quote.get('message_direction')!=message.get('message_direction')
            or (quote.get('sender_id') and message.get('sender_id') and quote.get('sender_id')!=message.get('sender_id'))
            or side not in ('bid','ofr')
            or fields.get('volume_lots') or quote['quote_id'] in _closed_quote_ids(state)):
        return False
    before = copy.deepcopy(fields)
    if per_price:
        price = float(per_price[1])
        if not (0<price<=15) or fields.get('net_price') or fields.get('full_price'):
            return False
        fields.update(yield_pct=price,anchor_yield_pct=price,raw_price_token=per_price[1])
        fields[side+'_yield_pct'] = price
        leg = (fields.get('market_prices') or {}).get(side)
        if leg:
            leg['value'] = price
    else:
        value = clause['value']
        if clause['delta']:
            base = fields.get(side+'_volume_wan')
            if base is None:
                return False
            value = float(Decimal(str(base))+clause['delta']*Decimal(str(value)))
        if value <= 0:
            return False
        fields[side+'_volume_wan']=fields['volume_wan']=value
        fields[side+'_volume_parts_wan'] = clause['parts'] if not clause['delta'] else [value]
    if before == fields:
        return True
    mid=message['message_id']
    quote.update(updated_message_id=mid,version=quote.get('version',1)+1,terms_changed_message_id=mid)
    quote.setdefault('source_message_ids',[]).append(mid)
    anchor=state['bond_anchors'].get(_field_anchor_key(state,fields))
    if anchor and anchor.get('last_quote_id')==quote['quote_id']:
        anchor.update({k:fields[k] for k in (side+'_yield_pct',side+'_volume_wan') if fields.get(k) is not None})
        anchor.update(updated_message_id=mid,last_yield_pct=fields.get('yield_pct'))
    _record_amendment(state,changes,target_type='quote',entity=quote,before_fields=before,after_fields=fields,
                      attribution_level='L5_TEMPORAL_FOCUS' if implicit else 'L2_REPLY_REFERENCE',
                      raw_tokens={},message_id=mid)
    _link_message_entity(state,mid,quote['quote_id'])
    for order in _active_inquiries(state):
        f = order['fields']
        if _is_focus_closed(state,order) or f.get('counter_market_quote_id')!=quote['quote_id']:
            continue
        if order.get('pending_partial'):
            _invalidate_sized_proposal(state,order)
        # 仅更新仍直接取自该档的对手价格或数量。独立议价有自己的证据，不能被行情替换。
        old_source = f.get('counter_market_source_message_id')
        derived = (not order.get('our_participated') and not order.get('created_by_our')
                   and order.get('updated_message_id')==old_source
                   and order.get('last_proposer')=='counter' and order.get('last_vol_proposer')=='counter')
        _stamp_counter_market(order,quote,state)
        order['source_quote_version'] = quote['version']
        if derived:
            if per_price:
                f['counter_yield_pct'] = order['firm_counter_yield_pct'] = fields[side+'_yield_pct']
            else:
                f['counter_volume_wan'] = fields[side+'_volume_wan']
                _set_size_parts(f,fields[side+'_volume_parts_wan'],'counter_')
            order.update(updated_message_id=mid,terms_changed_message_id=mid,
                         version=order.get('version',1)+1)
            order.setdefault('source_message_ids',[]).append(mid)
            _enrich_inquiry_bid_ofr_highlight(order)
            _link_message_entity(state,mid,order['inquiry_id'])
    quote_targets.append(quote['quote_id'])
    quotes.append(copy.deepcopy(quote))
    return True


def _invalidate_sized_proposal(state,order):
    old = order.pop('pending_partial',None)
    if old:
        source = state['sources'].get(old['message_id'])
        if source:
            source['invalid_terms'] = True


def _additional_execution(state, message, reference, plan):
    """明确再成交时只取唯一原单的券、方向、价格依据，新一笔没有原询价的余额或产品。"""
    if not plan.get('confirmed') or not _valid_trade_size(plan.get('quantity')) or reference.get('diverged'):
        return None
    if reference.get('has_reference') or message.get('target_quote_id'):
        candidates = _reply_deals(state, message)
        if not candidates:
            # 可以指向已结束的原询价。只借用唯一对应的成交事实，不能重新打开原单。
            refs = _lot_reference_ids(message, reference)
            orders = [i for i in state['inquiries'] if _lot_is_referenced(i, refs)]
            if len(orders) != 1 or not orders[0].get('deal_locked') or orders[0].get('source_withdrawn'):
                return None
            candidates = [d for d in _live_deals(state) if d.get('inquiry_id') == orders[0]['inquiry_id']]
    else:
        focus = state.get('conversation_focus') or {}
        if focus.get('stage') != 'deal':
            return None
        candidates = [d for d in _live_deals(state) if d['deal_id'] in (focus.get('ids') or ())]
    if plan.get('name'):
        candidates = [d for d in candidates if _turn_matches_name(d, plan['name'])]
    if len(candidates) != 1:
        return None
    basis = candidates[0]
    fields = basis['fields']
    side = fields.get('our_direction')
    sent = message['message_direction'] == 'sent'
    if (not _deal_on_message_day(state, basis, message) or _different_trade_sender(state, basis, message)
            or basis.get('status') in ('withdrawn', 'cancelled') or side not in ('bid', 'ofr')
            or not (fields.get('bond_code') or fields.get('bond_name'))
            or (plan.get('side') and (plan['side'] == side) != sent)
            or not any(fields.get(k) is not None for k in _OFFER_PRICE_KEYS)):
        return None
    # 未给价时沿用已明确的成交价型。新报收益率不能与上次净价被拼成一组。
    terms = {k: fields.get(k) for k in ('bond_code','bond_name','market','our_direction','exercise_flag','tenor_raw')}
    if plan.get('rate') is not None:
        if not 0 < plan['rate'] <= 15:
            return None
        terms.update(yield_pct=plan['rate'], our_price_form='收益率')
    else:
        terms.update({k: fields.get(k) for k in _OFFER_PRICE_KEYS})
        terms['our_price_form'] = fields.get('price_form') or '收益率'
    terms.update(volume_wan=plan['quantity'], filled_volume_wan=0.0, our_direction_source='previous_deal',
                 counterparty_institution_raw=fields.get('counterparty_name'),
                 counterparty_institution_from_session=fields.get('counterparty_from_session'))
    mid = message['message_id']
    iid = _alloc_id(state, 'inquiry', 'si')
    order = dict(inquiry_id=iid, business_quote_id='sqi-' + iid.split('-', 1)[1],
                 source_deal_id=basis['deal_id'], related_quote_ids=[], status='inquiring', version=0,
                 created_by_our=sent, our_participated=True, created_message_id=mid, updated_message_id=mid,
                 updated_turn_seq=state['turn_seq'], updated_epoch_hours=_message_epoch_hours(message.get('message_time')),
                 source_message_ids=[], last_proposer='our' if sent else 'counter',
                 counterparty_sender_id=message.get('sender_id') if not sent else basis.get('counterparty_sender_id'),
                 fields=terms)
    state['inquiries'].append(order)
    _upsert_bond_anchor(state, bond_code=terms.get('bond_code'), bond_name=terms.get('bond_name'),
                        market=terms.get('market'), inquiry_id=iid, message_id=mid)
    return order


def _sized_acceptance_target(state, message, reference, plan):
    """明确的另笔成交须重新建单。首次承接才匹配本次在谈提议。"""
    if plan.get('invalid'):
        return None
    if plan['extra']:
        return _additional_execution(state, message, reference, plan)
    refs = _lot_reference_ids(message, reference)
    focus = state.get('conversation_focus') or {}
    if reference.get('has_reference') and not refs:
        return None
    if not refs and focus.get('stage') not in ('inquiry', 'quote'):
        return None
    pool = []
    for order in state['inquiries']:
        if not _inquiry_on_message_day(state, order, message):
            continue
        if refs and not _lot_is_referenced(order, refs):
            continue
        if plan['name'] and not _turn_matches_name(order, plan['name']):
            continue
        if not refs and not plan['name'] and order['inquiry_id'] not in (focus.get('ids') or ()):
            continue
        if _is_focus_closed(state, order):
            continue
        if not order.get('source_withdrawn'):
            pool.append(order)
    if len(pool) != 1:
        return None
    order = pool[0]
    f = order['fields']
    sent = message.get('message_direction') == 'sent'
    side = f.get('our_direction')
    if (side not in ('bid','ofr') or f.get('our_direction_source') == 'default_bid'
            or not (f.get('bond_name') or f.get('bond_code'))
            or plan['side'] and ((plan['side'] == side) != sent)):
        return None
    base = f.get('volume_wan') or f.get('counter_volume_wan')
    if not base or plan['quantity'] > base + 1e-6:
        return None
    if not plan['confirmed']:
        # 提议人和被引用报价的发布人可以不同。记录当轮实际采用的价，不在确认轮重新猜。
        rate = plan['rate']
        if rate is None:
            price_source = 'counter_' if order.get('last_proposer')=='counter' else ''
            rate = f.get(price_source+'yield_pct')
        if not rate or not 0<rate<=15:
            return None
        plan['rate'] = rate
    else:
        party = 'counter' if sent else 'our'
        pending = order.get('pending_partial')
        if pending:
            source = state['sources'].get(pending['message_id']) or {}
            if (pending.get('version') != order.get('version') or pending.get('quantity') != plan['quantity']
                    or pending.get('proposer') != party or not pending.get('rate')
                    or source.get('invalid_terms') or source.get('withdrawn') or not source.get('partial_take_proposal')
                    or plan['rate'] is not None and not _num_close(plan['rate'],pending['rate'],tol=0)
                    or reference.get('ref_message_id') and reference['ref_message_id']!=pending.get('message_id')):
                return None
            plan['accepted_yield'] = pending['rate']
            return order
        if order.get('last_proposer') != party:
            return None
        prefix = 'counter_' if sent else ''
        if f.get(prefix+'yield_pct') is None or (plan['rate'] is not None and
                not _num_close(plan['rate'], f.get(prefix+'yield_pct'), tol=0)):
            return None
        if sent and (not order.get('firm_counter_yield_pct') and not f.get('counter_market_quote_id')
                     or f.get('counter_volume_wan') and plan['quantity'] > f['counter_volume_wan']):
            return None
    return order


def _partial_reply(state,message,text,reference):
    """只确认本次有效提议，裸确认不能回落到父单原量。"""
    if len(text)>90 or not any(o.get('pending_partial') for o in state['inquiries']):
        return None
    is_ack = _is_pure_ack(text)
    core = re.sub(r'^(?:(?:好的?|可以|行|ok+)[,，\s]*)?(?:确认|确定)?(?=成交|done)', '', text.strip(), flags=re.I)
    match = ORAL_DONE_RE.fullmatch(_strip_confirm_decor(core))
    if not (is_ack or match):
        return None
    mid = reference.get('ref_message_id')
    refs = _lot_reference_ids(message,reference)
    focus = state.get('conversation_focus') or {}
    members = [o for o in state['inquiries'] if o.get('pending_partial')
               and (_lot_is_referenced(o,refs) if refs else o['inquiry_id'] in (focus.get('ids') or ()))]
    if not members:
        return None
    if len(members)!=1:
        return {'invalid':True}
    order = members[0]
    pending = order['pending_partial']
    prompt = mid
    if not prompt:
        for previous in reversed(state.get('seen_message_ids',())[:-1]):
            source = state['sources'].get(previous) or {}
            if _is_consider_request(source.get('raw_text') or '') and not (
                    source.get('withdrawn') or source.get('invalid_terms')):
                continue
            prompt=previous
            break
    src = (state.get('sources') or {}).get(prompt) or {}
    if (pending.get('message_id')!=prompt or src.get('withdrawn') or src.get('invalid_terms')
            or not src.get('partial_take_proposal')):
        return {} if is_ack else {'invalid':True}
    amount = (match[1] or match[2]) if match else None
    if amount and not _num_close(parse_volume_expr(amount)[0],pending.get('quantity')):
        return {'invalid':True}
    return dict(name='',quantity=pending['quantity'],confirmed=True,rate=None,side=None,extra=False)


def _commit_sized_action(state,message,order,plan,deals,items,targets,intents):
    mid, iid = message['message_id'],order['inquiry_id']
    f = order['fields']
    qty = plan['quantity']
    if not plan['confirmed']:
        proposal = dict(quantity=qty,rate=plan['rate'],proposer='our' if message['message_direction']=='sent' else 'counter',
                        version=order['version'],message_id=mid)
        _invalidate_sized_proposal(state,order)
        order['pending_partial'] = proposal
        state['sources'][mid]['partial_take_proposal'] = proposal
        intents.append('PARTIAL_PROPOSAL')
    else:
        _emit_oral_done_deal(state,order,None,message,deals,items,message['raw_text'],
                             explicit_volume_wan=qty,proposal=f,
                             accepted_yield=plan.get('accepted_yield'))
        order.update(version=order.get('version',1)+1,updated_message_id=mid)
        order.pop('pending_partial',None)
        order.pop('has_pending_ask',None)
        order['source_message_ids'].append(mid)
        intents.append('MATCH_CONFIRM')
    targets.append(iid)
    _link_message_entity(state,mid,iid)


def _supplemented_offer_for_action(state, message, text):
    """只有方向、没有量价和成交词时，可以定位唯一单独补过方向的对手盘。不能据此直接成交。"""
    focus = state.get('conversation_focus') or {}
    explicit = state.get('recent_directed_quote_ids') or []
    if (message.get('message_direction') != 'sent' or focus.get('stage') != 'quote'
            or len(focus.get('ids') or ()) < 2 or len(explicit) != 1
            or message.get('target_quote_id') or message.get('reply_to_message_id')
            or re.search(r'\d|[?？]|成交|拍板|改|撤|(?:这|那)(?:只|个|笔)|上面|上笔|都|全|done|tkn|gvn', text, re.I)
            or CONDITIONAL_RE.search(text) or ACK_CTX_NEGATION_RE.search(text)):
        return None
    side = {'bid': 'ofr', 'ofr': 'bid'}.get(_our_deal_word_direction(text))
    if not side:
        return None
    quotes = [q for q in state['quotes'] if q.get('status') == 'active' and q.get('message_direction') == 'received'
              and q['fields'].get('quote_side') == side and q['fields'].get(side + '_yield_pct') is not None
              and q['fields'].get(side + '_volume_wan') and not q.get('reference_only')]
    if len(quotes) != 1 or quotes[0]['quote_id'] != explicit[0]:
        return None
    quote = quotes[0]
    if (not quote['fields'].get('supplemented_side_on_message_id') or quote['quote_id'] in _closed_quote_ids(state)
            or _quote_turn(quote) <= int(state.get('last_closed_turn_seq') or 0)
            or not _can_supplement_exercise(state, message, quote['quote_id'])):
        return None
    return quote


_QUOTED_TAKE = re.compile(
    rf'^\s*(?:(\d{{2,4}}|\d{{1,2}}\.\d+%?)\s*)?(?:我方|我)?\s*'
    rf'(点|收|要|拿|给我|给你|tkn|gvn)(?:了|一下)?\s*({_SPOT_SIZE_EXPR})[!！。~～\s]*$', re.I)


def _unique_priced_offer(state, message, reference, offers, action):
    """给定明确被引的多券表，独立价格只能在对侧可执行行情中精确选一档。"""
    token = action[1]
    if not token or not _EXPLICIT_VOL_UNIT_RE.search(action[3]):
        return None
    side = 'bid' if action[2].lower() in ('给你', 'gvn') else 'ofr'
    matched = []
    for q in offers:
        fields = q['fields']
        leg = (fields.get('market_prices') or {}).get(side) or {}
        if (q.get('message_direction') != 'received' or q.get('reference_only')
                or leg.get('risk') or leg.get('kind') not in (None, 'Y')):
            continue
        value = fields.get(side + '_yield_pct')
        if value is None:
            continue
        price = float(token.rstrip('%')) if '.' in token else resolve_shorthand_yield(token, value)
        if price is not None and _num_close(price, value):
            matched.append(q)
    if len(matched) != 1 or matched[0]['quote_id'] in _closed_quote_ids(state):
        return None
    quote = matched[0]
    qid = quote['quote_id']
    if _can_supplement_exercise(state, message, qid):
        return qid
    # 老接口允许两条消息同时缺时间。只允许显式引用在册的当前版本做询价，
    # 不按默认日期连接其他单据，也不授权成交或修改原挂单。
    origin = quote.get('updated_message_id') or quote.get('source_message_id')
    src = state['sources'].get(origin)
    if (src and origin == reference.get('ref_message_id') and origin != message['message_id']
            and not src.get('message_time') and not message.get('message_time')
            and state.get('business_date') == '1970-01-01' and origin in state['seen_message_ids']
            and not src.get('withdrawn') and not src.get('invalid_terms')
            and qid in (state['message_quote_links'].get(origin) or [])
            and not any(qid in (i.get('related_quote_ids') or ()) for i in state['inquiries'])):
        return qid
    return None


def _acceptance_scope_issue(state, message, reference, text):
    """拍板、动作加量和口头成交共用引用与多券范围校验。定向整组提议仍按原组校验。"""
    if (not _our_deal_word_direction(text) and not re.search(
            r'成交|拍板|(?<![a-z])(?:done|gvn|tkn)(?![a-z])', text, re.I)):
        return None
    if (_is_pure_ack(text) or CONDITIONAL_RE.search(text) or ACK_CTX_NEGATION_RE.search(text)
            or re.search(r'改|撤|更正|调整|取消|作废|另起|继续|再来|再出', text)):
        return None
    refs = _lot_reference_ids(message, reference)
    referenced = bool(reference.get('has_reference') or message.get('target_quote_id'))
    if referenced:
        failure = _spot_reference_failure(state, message, reference, text)
        if failure:
            return failure
        if _quote_reference_conflict(state, message, reference, text, accepting=True):
            return 'REFERENCE_TARGET_CONFLICT'
    focus = state.get('conversation_focus') or {}
    ids = refs if referenced else set(focus.get('ids') or ()) if focus.get('stage') == 'quote' else set()
    if len(ids) < 2:
        return None
    # 同一轮可能同时挂接询价编号和其报价编号。只数真正的独立报价。
    offers = [q for q in state['quotes'] if q['quote_id'] in ids and q.get('status') == 'active']
    if len(offers) < 2 or not any(q.get('independent_market') for q in offers):
        return None
    if (BATCH_TAKE_RE.search(text) or _collective_instruction(text)
            or _match_explicit_bonds_in_text(state, text)[0] or _bond_mention_starts(text, state)):
        return None
    if referenced and message.get('message_direction') == 'sent':
        action = _QUOTED_TAKE.fullmatch(text)
        if action:
            if not action[1]:
                return 'UNBOUND_TAKE'
            selected = _unique_priced_offer(state, message, reference, offers, action)
            if selected:
                reference['resolved_offer_id'] = selected
                return None
    if not referenced and (len(_pending_batch(state, refs, False)) > 1
                           or _supplemented_offer_for_action(state, message, text)
                           or ids == set(state.get('recent_directed_quote_ids') or ())):
        return None
    return 'AMBIGUOUS_BATCH_TARGET'


def _route_spot_edit(state, message, reference, text, intents, deals, changes, items, targets, issues, gates, attr,
                     quotes, quote_targets):
    """处理明确的主动改单。其他动作继续交原有报价、议价和正式单据分支。"""
    if message.get('conversation_type')=='group':
        return False
    mid = str(message['message_id'])
    focus = state.get('conversation_focus') or {}
    def hold(reason):
        if reason!='NO_ACTION' and not any(e.get('code')==reason for e in issues):
            issues.append({'message_id':mid,'code':reason})
        intents.append('CHAT')
        gates.append('DEAL_LOCKED' if focus.get('stage')=='deal' else 'NO_TARGET')
        attr.append(('UNRESOLVED','修改未生效，缺少有效目标、条件或存在明确冲突'))
        state['sources'][mid]['invalid_terms']=True
        if reason in ('DEAL_AMEND_TARGET_CONFLICT','AMBIGUOUS_BATCH_TARGET','AMBIGUOUS_INQUIRY_TARGET'):
            state['sources'][mid]['missing_edit_target']=True
        return True
    scope_issue = _acceptance_scope_issue(state, message, reference, text)
    if scope_issue == 'UNBOUND_TAKE':
        # 没有券或价格的承接意向不绑定单据，也不失效原始盘口。
        intents.append('CHAT')
        return True
    if scope_issue:
        return hold(scope_issue)
    if (focus.get('stage')=='reference' and not reference['has_reference'] and not message.get('target_quote_id')
            and not _TICKET_AGREEMENT.search(text) and not _NEW_TRADE_RE.search(text)
            and re.search(r'改|撤|取消|换户|更正|加量|减量|变更|调整|作废|(?:账户|产品|户名)[为是：:]',text)):
        # 参考资料没有可修改的订单。旧量校验、改户、撤单也必须先过这一层。
        anchors = _match_explicit_bonds_in_text(state,text)[0]
        if len(anchors)!=1:
            return hold('MISSING_ORDER_TARGET')
    if len(text)<=160 and (_REFUSED_TERMS_RE.search(text) or re.match(
            r'(?:先|暂时|现在)?(?:不行|不可以|不做|不要|不能成交|不给|撤掉|算了|做不了|拿不了|不接受|等一?下|'
            r'我(?:再)?(?:问|看|确认)(?:问|看|一下)?(?:再说|再定)?)',text.strip())):
        refs = _lot_reference_ids(message,reference)
        for candidate in state['inquiries']:
            proposal=candidate.get('pending_partial')
            if not proposal or not (_lot_is_referenced(candidate,refs) if refs else
                                    candidate['inquiry_id'] in (focus.get('ids') or ())):
                continue
            _invalidate_sized_proposal(state,candidate)
    sized = spot_sized_action(text) or _partial_reply(state,message,text,reference)
    if sized and (state.get('inquiries') or sized.get('extra')):
        if CONDITIONAL_RE.search(text) or ACK_CTX_NEGATION_RE.search(text) or QUESTION_MARKER_RE.search(text):
            return hold('NO_ACTION')
        order = _sized_acceptance_target(state,message,reference,sized)
        if order is None:
            return hold('DEAL_VOLUME_CONFLICT')
        _commit_sized_action(state,message,order,sized,deals,items,targets,intents)
        attr.append(('L2_REPLY_REFERENCE' if reference['has_reference'] else 'L5_TEMPORAL_FOCUS',
                     '独立新成交，原成交不变' if sized.get('extra') else '按本轮明确承接数量处理'))
        gates.append('SIZED_ACCEPTANCE')
        return True
    editing = re.search(r'改|撤|更正|取消|作废|增加|减少|调整|变更',text)
    if not reference['has_reference'] and not message.get('target_quote_id') and focus.get('stage')=='inquiry':
        active = [o for o in _active_inquiries(state) if not _is_focus_closed(state,o)]
        if len(active)>1 and re.fullmatch(r'改[到成为]?\s*\d{3,5}',text) and not re.search('00$',text):
            return hold('AMBIGUOUS_INQUIRY_TARGET')
        take = re.fullmatch(r'我\s*(买|收|卖|出)\s*'+_SPOT_SIZE_EXPR,text,re.I)
        if take and message.get('message_direction')=='sent':
            expected = 'bid' if take[1] in ('买','收') else 'ofr'
            if any(o['inquiry_id'] in focus['ids'] and o['fields'].get('our_direction') not in (None,expected)
                   and o['fields'].get('our_direction_source')!='default_bid' for o in active):
                return hold('AMBIGUOUS_INQUIRY_TARGET')
    if editing and (reference['has_reference'] or message.get('target_quote_id')):
        conflict = _spot_reference_failure(state,message,reference,text)
        if conflict:
            return hold(conflict)
    numbered = re.fullmatch(
        r'\s*(第\s*(?:[一二三四五六七八九]|\d{1,2})\s*(?:笔|条|单))\s*(?:补充?|加上)\s*'
        r'约定号\s*[:：]?\s*【?([A-Za-z0-9]{1,24})】?\s*[,，;；]\s*((?:(?:本方|我方|对方|对手方)?'
        r'(?:产品户?|户名|账户)?)?(?:改|更正|换).+)',text)
    if numbered:
        label = re.sub(r'\s+','',numbered[1])
        selection = _reply_deals(state,message) if reference['has_reference'] else (
            [_deal_by_id(state,did) for did in focus.get('group_ids',())] if focus.get('stage')=='deal' else [])
        if (not selection or any(not row or not _deal_on_message_day(state,row,message) for row in selection)
                or len({row.get('source_message_id')for row in selection})!=1):
            return hold('DEAL_AMEND_TARGET_CONFLICT')
        wanted = _collective_count(label[1:-1])
        if not wanted or wanted>len(selection):
            return hold('DEAL_AMEND_TARGET_CONFLICT')
        row = selection[wanted-1]
        action = _deal_product_instruction(state,dict(message,target_quote_id=row['deal_id']),numbered[3])
        if (not action or action[0] is not row or not action[2]
                or row['fields'].get('agreement_no') not in (None,'',numbered[2])
                or any(d is not row and _deal_on_message_day(state,d,message)
                       and d['fields'].get('agreement_no')==numbered[2] for d in _live_deals(state))):
            return hold('DEAL_AMEND_TARGET_CONFLICT')
        props = {action[1]:action[2]}
        proof = _deal_products(message,props,row,issues)
        if issues or action[1] not in props:
            return hold('DEAL_AMEND_TARGET_CONFLICT')
        if _apply_deal_amendment(state,row,message,changes,agreement_no=numbered[2],
                                 product_evidence=proof,attribution_level='L2_REPLY_REFERENCE',**props):
            intents.append('DEAL_AMEND')
            deals.append(copy.deepcopy(row))
            items.append(copy.deepcopy(row))
        else:
            intents.append('ACK')
        gates.append('COLLECTIVE_INSTRUCTION')
        attr.append(('L2_REPLY_REFERENCE','按成交原组行序补约定号与产品'))
        return True
    agreement = re.fullmatch(
        r'(?:把|将)?(?:原|之前|之前的|原先的|原来)(?:约定号)?\s*([A-Za-z0-9]{1,24})\s*(?:那|这)?'
        r'(?:笔|张|单)(?:成交)?(?:的)?\s*((?:成交)?(?:数量|量|金额|清算|交割)?(?:修改|改|更正|调整).+)',text)
    if agreement and state.get('deals'):
        matching = [d for d in _live_deals(state) if _deal_on_message_day(state,d,message)
                    and d['fields'].get('agreement_no')==agreement[1]]
        if len(matching)!=1 or (reference['has_reference'] and matching[0] not in _reply_deals(state,message)):
            return hold('DEAL_AMEND_TARGET_CONFLICT')
        message = dict(message,target_quote_id=matching[0]['deal_id'])
        text = agreement[2]
        if not spot_edit_program(text):
            return hold('DEAL_AMEND_TARGET_CONFLICT')
    if editing and re.search(r'价格?|收益率',text) and not reference['has_reference']:
        direction = re.search(r'(?<![a-z])(bid|ofr|offer)(?![a-z])',text,re.I)
        if direction and focus.get('stage')=='inquiry':
            side = 'bid' if direction[1].lower()=='bid' else 'ofr'
            if message.get('message_direction')=='received':
                side = 'ofr' if side=='bid' else 'bid'
            if any(q['inquiry_id'] in focus['ids'] and q['fields'].get('our_direction') not in (None,side)
                   and q['fields'].get('our_direction_source')!='default_bid' for q in state['inquiries']):
                return hold('REFERENCE_TARGET_CONFLICT')
    # 先识别双值换量，原量是校验字段，不能当作简称或价格。
    if editing:
        protected, anchors = _quantity_view(state,text)
        if (anchors == [] and not re.search('改券|简称|更正券名|补充券码|另起|新报',text)
                and re.search(r'量|面值|面额|金额|价格?|收益率|改[为到成至]?\s*[\d.]',text)):
            # 补名由同券校验负责。首行新报价的续行更正交给原逐行解析，不得借此切到旧单。
            if '\n' not in text and _BOND_IDENTITY_CHANGE.match(text):
                return False
            head, sep, tail = text.partition('\n')
            if (sep and not reference['has_reference'] and not message.get('target_quote_id')
                    and _EXPLICIT_QUOTE_DIR_RE.search(text) and re.search(r'\d+\.\d+', head)
                    and not re.search(r'改|更正|调整|变更', head)
                    and not _match_explicit_bonds_in_text(state, text)[0]):
                stated = {head[a:b].upper() for a, b in _instrument_spans(head)}
                if stated and all(tail[a:b].upper() in stated for a, b in _instrument_spans(tail)):
                    return False
            return hold('BOND_IDENTITY_CONFLICT')
        if _quantity_replacement(protected.strip()):
            return False
    extra_supply = not issues and _extra_supply_plan(state, message, reference, text)
    plan = extra_supply or spot_edit_program(text)
    if editing or extra_supply:
        market = _edit_market_order(state,message,reference,text,plan,quotes,quote_targets,changes)
        if market is False:
            return hold('REFERENCE_TARGET_CONFLICT')
        if market:
            intents.append('COUNTER_QUOTE' if quotes else 'ACK')
            attr.append(('L2_REPLY_REFERENCE' if reference.get('has_reference') else 'L5_TEMPORAL_FOCUS',
                         '更新当前报价档位，不改变询价与成交'))
            return True
    if not plan:
        return False
    if plan.get('blocked'):
        return hold(plan['blocked'])
    if (not reference['has_reference'] and not message.get('target_quote_id')
            and not plan.get('kind') and not plan.get('exclude') and len(plan['clauses'])==1
            and not plan['clauses'][0]['name'] and not plan['clauses'][0].get('all')
            and re.fullmatch(r'改(?:为|成)?\s*\d[\d,，.]*',text)
            and any((state['sources'].get(q)or{}).get('missing_edit_target')
                    for q in state.get('seen_message_ids',())[-2:-1])):
        return hold('DEAL_AMEND_TARGET_CONFLICT')
    # 已经逐句验过单位、分项和增减量时，不再用旧整句正则把它们解析成无效价格或日期。
    whole_group = any(x.get('all') for x in plan['clauses'])
    if (whole_group and not plan['exclude'] and len(plan['clauses']) == 1
            and plan['clauses'][0]['field']=='settlement_raw' and _collective_instruction(text)):
        return False
    if not focus and not reference['has_reference'] and not message.get('target_quote_id') and not plan['kind']:
        return False
    stage,pool = _spot_edit_scope(state,message,reference,plan)
    if stage=='quote' or plan['kind']=='quote':
        return False
    if not pool or (plan['kind'] and plan['kind']!=stage):
        return hold('DEAL_AMEND_TARGET_CONFLICT' if plan['kind']=='deal' else 'AMBIGUOUS_INQUIRY_TARGET')
    if whole_group and (len(pool)<2 or issues):
        return hold('AMBIGUOUS_BATCH_TARGET')
    if stage=='inquiry' and message.get('message_direction')=='received' and any(
            q.get('counterparty_sender_id') and q['counterparty_sender_id']!=message.get('sender_id') for q in pool):
        return hold('REFERENCE_TARGET_CONFLICT')
    ops = _spot_edit_values(state,message,plan,stage,pool)
    if not ops:
        return hold('AMBIGUOUS_BATCH_TARGET' if len(pool)>1 or plan['exclude'] else 'DEAL_VOLUME_CONFLICT')
    level = 'L2_REPLY_REFERENCE' if reference['has_reference'] or message.get('target_quote_id') else 'L5_TEMPORAL_FOCUS'
    for row,props in ops:
        if props.get('cancel'):
            _withdraw_deal(state,row,mid,targets)
            intents.append('CANCEL')
        elif stage=='deal':
            if not _apply_deal_amendment(state,row,message,changes,attribution_level=level,**props):
                continue
            intents.append('DEAL_AMEND')
        else:
            changed=False
            for k,v in props.items():
                if k!='volume_parts_wan':
                    changed |= _revise_order_term(state,message,row,k,v,level,changes,parts=props.get('volume_parts_wan'))
            if changed:
                _link_message_entity(state,mid,row['inquiry_id'])
                targets.append(row['inquiry_id'])
                _set_focus(state,row['inquiry_id'])
                intents.append('MODIFY')
                items.append(copy.deepcopy(row))
            continue
        deals.append(copy.deepcopy(row))
        items.append(copy.deepcopy(row))
        if row.get('inquiry_id') and _deal_on_message_day(state,row,message):
            targets.append(row['inquiry_id'])
    if not intents:
        intents.append('ACK')
    if len(deals)>1:
        state['sources'][mid]['group_revision_ids']=[x['deal_id'] for x in deals]
    state['sources'][mid]['scoped_change'] = True
    state['sources'][mid]['edit_ranges']=[
        [item['start'],item['end'],item['target_ids'],item['field']] for item in plan['clauses']
    ] + plan.get('protected',[])
    gates.append('CANCEL' if 'CANCEL' in intents else 'COLLECTIVE_INSTRUCTION')
    attr.append((level,'按引用及当前业务阶段定位，逐项核验修改范围'))
    return True


def _collective_instruction(raw):
    """只接整句明确的复数指令。范围词本身不改变交易意图。"""
    compact = re.sub(r'\s+', '', raw)
    if _COLLECTIVE_PARTIAL_RE.search(compact) and _COLLECTIVE_ACTION_RE.search(compact):
        return 'partial', None, '', ''
    if len(raw) > 260 or '\n' in raw:
        return None
    text = _strip_confirm_decor(_ack_core(raw))
    text = _COLLECTIVE_LEAD_ACK_RE.sub('', text)
    shared = re.fullmatch(r'(?:这)?([两俩一二三四五六七八九十]|[1-9]\d?)(?:笔|单|只|个)(一共|合计|总共|各|每笔)(?:改为|改成)?(.+)', compact)
    if shared:
        count = _collective_count(shared[1])
        if shared[2] in ('各', '每笔'):
            return 'volume_wan', count, '', parse_single_volume(shared[3])
        return 'partial', count, '', ''
    if not re.search(r'都|全|均|所有|all', text, re.I):
        return None
    compact = re.sub(r'\s+', '', text)
    match = _COLLECTIVE_SCOPE_RE.match(compact)
    if not match:
        return ('done', None, '', '') if re.fullmatch(r'(?:成交了?|done)all', compact, re.I) else None
    count = _collective_count(match['count'])
    kind = match['kind'] or ''
    body = (match['field'] or '') + compact[match.end():]
    body = re.sub(r'^(数量|量|金额|清算|交割)(?:都|全都|全部)', r'\1', body)
    if not body:
        return ('accept', count, kind, '') if compact.lower() in ('all', '全部', '全') else None
    if _COLLECTIVE_DONE_RE.fullmatch(body):
        return 'done', count, kind, ''
    if _COLLECTIVE_TAKE_RE.fullmatch(body):
        # “可以”只是语气，方向只看其后的动作词。
        return 'accept', count, kind, re.sub(r'^可以', '', body)
    if _COLLECTIVE_CANCEL_RE.fullmatch(body):
        return 'cancel', count, kind, ''
    # 对范围不明的限制词和问句不能拆掉半句后回退到单笔询价或最后一张成交。
    if (QUESTION_MARKER_RE.search(text) or _PRODUCT_AMEND_NON_ASSERTIVE.search(text)
            or CONDITIONAL_RE.search(text) or _AMEND_REFUSAL.search(text)
            or re.search(r'除|但|部分|另外|其中|合计|一共|总共|暂缓|先别|都不|全部不', text)):
        return ('hold', count, kind, '') if re.search(r'改|换|成交|done|清算|交割|明天|今天', body, re.I) else None
    done = re.fullmatch(r'(?:确认)?(?:done|成交了?|成了)[,，:：]*(.+?)|(.+?)[,，:：]*(?:done|成交了?|成了)', body, re.I)
    clear = re.fullmatch(
        r'(?:统一)?(?:改|更改|修改|更正|调整)?(?:清算|交割|结算)?(?:时间|日期|日)?'
        r'(?:改|更改|修改|更正|调整)?(?:为|成|到|至|是|按|走)?(?:[:：])?'
        r'((?:今天|今日|明天|明日)(?:\+\d{1,2})?|[Tt]?\+\d{1,2}|'
        r'(?:\d{4}[-/.])?\d{1,2}[./月-]\d{1,2}日?(?:\+\d{1,2})?|\d{4}\+\d{1,2})'
        r'(?:清算|交割|结算|做)?(?:吧|哈|啦)?', (done[1] or done[2]) if done else body,
    )
    if clear:
        token = clear[1].replace('明日', '明天').replace('今日', '今天').upper()
        if token in ('明天', '今天'):
            token += '+0'
        # 单独的小数可能是收益率，不从裸价推断交割日期。
        if re.fullmatch(r'\d{1,2}\.\d{1,2}', token) and not re.search(r'交割|清算|结算', body):
            return 'invalid', count, kind, ''
        return 'settle_done' if done else 'settlement_raw', count, kind, token
    if done:
        return 'invalid', count, kind, ''
    if _PRODUCT_CHANGE_RE.search(body):
        amount = _COLLECTIVE_QTY_RE.fullmatch(body)
        if amount and (re.search('量|面值|金额', body) or _EXPLICIT_VOL_UNIT_RE.search(amount[1])):
            return 'volume_wan', count, kind, parse_single_volume(amount[1])
        ex = re.fullmatch(r'(?:行权|到期)?(?:修改|更改|变更|改|更正|调整)(?:为|成)?(行权|到期)', body)
        if ex:
            return 'exercise_flag', count, kind, ex[1]
        if _PRODUCT_LABEL_RE.search(body):
            return 'product', count, kind, body
        return 'invalid', count, kind, ''
    if re.search(r'成交|done|(?:^|各)\d+(?:\.\d+)?(?:kw?|ed?|w|千万|亿元?|万元?)$', body, re.I):
        return 'invalid', count, kind, ''
    return None


def _collective_targets(state, message, reference):
    """先用明确引用。否则只看相邻的同批单据或同一人连续点名的交易。"""
    if reference.get('diverged'):
        return '', []
    if reference.get('has_reference') or message.get('target_quote_id'):
        deals = _reply_deals(state, message)
        if deals:
            return 'deal', deals
        refs = _lot_reference_ids(message, reference)
        orders = [q for q in state['inquiries'] if _lot_is_referenced(q, refs)]
        return 'order', orders
    by_id = {d['deal_id']: d for d in state.get('deals', ())}
    focus = state.get('conversation_focus') or {}
    original_group = focus.get('group_ids') or []
    if focus.get('stage') == 'deal' and len(original_group)>1 and focus.get('business_date')==_business_date(message):
        active = [by_id[i] for i in original_group if i in by_id and by_id[i].get('status') in ('matched','confirmed')]
        if len(active)!=len(original_group):
            return '',[]
        return 'deal',active
    orders = {q['inquiry_id']: q for q in state['inquiries']}
    now = _message_epoch_hours(message.get('message_time'))
    group = []
    domain = ''
    speaker = None
    for mid in reversed(state['seen_message_ids'][:-1]):
        src = state['sources'].get(mid) or {}
        sender = (src.get('message_direction'), src.get('sender_id'))
        if not src or src.get('withdrawn') or (speaker and speaker != sender):
            break
        if sender[0] == message.get('message_direction') and sender[1] and sender[1] != message.get('sender_id'):
            break
        if src.get('dialog_signature') and src['dialog_signature'] != _dialog_signature(message):
            break
        when = _message_epoch_hours(src.get('message_time'))
        if (now is None) != (when is None):
            break
        if now is not None and (not 0 <= round((now - when) * 3600, 6) <= 300
                                or _business_date(src) != _business_date(message)):
            break
        linked = state['message_quote_links'].get(mid) or ()
        drows = [by_id[k] for k in linked if k in by_id]
        irows = [orders[k] for k in linked if k in orders]
        if drows:
            if any(not _deal_on_message_day(state, d, message) or d.get('status') not in ('matched', 'confirmed')
                   for d in drows):
                return '', []
            if any(q['inquiry_id'] not in {d.get('inquiry_id') for d in drows} for q in irows):
                break
            kind, batch = 'deal', drows
        elif irows:
            if any(q.get('updated_message_id') != mid for q in irows):
                break
            kind, batch = 'order', irows
        else:
            break
        if group and (kind != domain or len(batch) > 1):
            break
        if kind == 'deal' and len(batch) == 1 and src.get('single_trade_id') != drows[0]['deal_id']:
            # 较早的流程没有单笔确认标记。只认原确认链末端，不把询价关联、改量或普通应答当作成交。
            only = drows[0]
            chain = _deal_chain(only)
            if (not chain or chain[-1].get('message_id') != mid
                    or set(linked).difference({only['deal_id'], only.get('inquiry_id')})):
                break
        if any(row in group for row in batch):
            break
        domain, speaker = kind, sender
        group[:0] = batch
        if len(batch) > 1 or src.get('has_reference'):
            break
    return domain, group


def _collective_deal_changes(state, message, targets, field, value, issues):
    """整组先校验，再逐笔调用普通改单。共享同一询价的不同成交可各自调整。"""
    changes = []
    for deal in targets:
        fields = deal['fields']
        if field == 'product':
            action = _deal_product_instruction(state, dict(message, target_quote_id=deal['deal_id']), value)
            if not action or action[0] is not deal or not action[2]:
                return []
            delta = {action[1]: action[2]}
            proof = _deal_products(message, delta, deal, issues)
            if not delta or issues:
                return []
        else:
            delta, proof = {field: value}, None
        if field == 'volume_wan':
            if (not value or not _valid_trade_size(value)
                    or any(len(fields.get(k) or ()) > 1 for k in ('account_allocations', 'counterparty_account_allocations'))):
                return []
        changes.append((deal, delta, proof))
    return changes


def _revise_order_term(state, message, order, key, value, level, amendments, *, token=None, parts=None):
    """单笔量变和整组变更复用询价版本、剩余量及修订记录。"""
    f = order['fields']
    if f.get(key) == value and not (parts and len(parts) > 1):
        return False
    before = copy.deepcopy(f)
    f[key] = value
    if key == 'settlement_raw':
        enrich_delivery_date_fields(f, message.get('message_time'))
    elif key == 'exercise_flag':
        f.update(exercise_type=value, is_exercise=value == '行权')
    else:
        own = key == 'volume_wan'
        speaker = 'our' if own else 'counter'
        _set_size_parts(f, parts, '' if own else 'counter_')
        if own:
            f['remaining_volume_wan'] = max(0, value - (f.get('filled_volume_wan') or 0))
        order.update(last_proposer=speaker, last_vol_proposer=speaker)
        if not (token and own and order.get('status') == 'inquiring'):
            order['status'] = 'negotiating'
        order.pop('limited_size_offer', None)
        order.pop('has_pending_ask', None)
    mid = message['message_id']
    order['source_message_ids'].append(mid)
    order.update(version=order['version'] + 1, updated_message_id=mid, updated_turn_seq=state['turn_seq'],
                 updated_epoch_hours=_message_epoch_hours(message.get('message_time')))
    _enrich_inquiry_bid_ofr_highlight(order)
    _record_amendment(state, amendments, target_type='inquiry', entity=order,
                      before_fields=before, after_fields=f, attribution_level=level,
                      raw_tokens={key: (token, None)} if token else {}, message_id=mid)
    return True


def _align_oral_done(state, inq, is_sent, amount):
    """口头成交逐笔对齐被接受的整组价量。分笔成交不改变原询价总额。"""
    f = inq['fields']
    if _align_accepted_price(f, from_counter=is_sent):
        echo = not is_sent and _active_echo_terms(state, inq)
        accepted = amount if amount is not None else f.get('counter_volume_wan' if is_sent or echo else 'volume_wan')
        if accepted is not None:
            if is_sent or echo:
                f['volume_wan'] = accepted
                f['remaining_volume_wan'] = max(0, accepted - (f.get('filled_volume_wan') or 0))
            if not is_sent:
                f['counter_volume_wan'] = accepted
        inq['last_proposer'] = 'counter' if is_sent else 'our'
    _enrich_inquiry_bid_ofr_highlight(inq)


def _collective_action(state, message, reference, raw, *, intents, deal_results, amendment_results,
                       current_items, target_ids, target_quote_ids, issues, gates, attribution, quote_results=None):
    cmd = _collective_instruction(raw)
    if not cmd:
        return False
    if message.get('conversation_type') == 'group':
        gates.append('GROUP_COLLECTIVE_BLOCKED')
        attribution.append(('UNRESOLVED', '群聊不执行整组指令，未修改状态或成交'))
        intents.append('CHAT')
        return True
    field, count, kind, value = cmd
    mid = message['message_id']
    quoted = bool(reference.get('has_reference') or message.get('target_quote_id'))
    level = 'L2_REPLY_REFERENCE' if quoted else 'L5_TEMPORAL_FOCUS'

    def reject(code='AMBIGUOUS_BATCH_TARGET'):
        if code and not issues:
            issues.append({'message_id': mid, 'code': code})
        attribution.append(('UNRESOLVED', '整组指向或条件未明确，未修改单笔或创建成交'))
        gates.append('NO_TARGET' if code else 'HOLD_CHAT')
        intents.append('CHAT')
        return True

    if field == 'hold':
        return reject(None)
    if field == 'partial':
        return reject()
    if field == 'invalid':
        return reject('DEAL_AMEND_TARGET_CONFLICT')
    if field in ('settlement_raw', 'settle_done') and not resolve_delivery_date(value, message.get('message_time')):
        return reject('DEAL_AMEND_TARGET_CONFLICT')
    domain, batch = _collective_targets(state, message, reference)
    sent = message.get('message_direction') == 'sent'
    if field == 'accept' and not sent and not value and len(batch) == 1 and domain == 'order':
        # 只有一笔在谈时保留对手全额接受的单笔语义。
        return False
    if field == 'accept' and sent and BATCH_TAKE_RE.search(_ack_core(raw)):
        # 仍由已有的报价承接分支处理分组行情，不能在这里放大为正式成交。
        return False
    if field == 'accept' and sent and not batch and domain != 'deal':
        refs = _lot_reference_ids(message, reference)
        quotes = _batch_take_targets(state, message, raw, refs, quoted)
        buy = not re.match('给你|gvn|given', value, re.I)
        side = 'ofr' if buy else 'bid'
        if (len(quotes) < 2 or (count and len(quotes) != count)
                or any(row['fields'].get('quote_side') != side or row.get('message_direction') != 'received'
                       or _blocked_price_leg(row, side, issues) for row in quotes)):
            return reject()
        if not _take_quote_group(state, quotes, message, 'bid' if buy else 'ofr', current_items,
                                 target_ids, target_quote_ids, issues):
            return reject()
        intents.append('MATCH_CONFIRM')
        gates.append('COLLECTIVE_INSTRUCTION')
        attribution.append((level, f'逐笔承接本组 {len(target_ids)} 笔对手报价'))
        return True
    if (len(batch) < 2 or (count and len(batch) != count) or issues
            or (kind.startswith('成交') and domain != 'deal') or (kind.startswith('询价') and domain != 'order')):
        return reject()
    if domain == 'deal':
        if field in ('done', 'accept'):
            return reject(None)
        if field == 'cancel':
            for deal in batch:
                _withdraw_deal(state, deal, mid, target_ids)
                deal_results.append(copy.deepcopy(deal))
                current_items.append(copy.deepcopy(deal))
            intents.append('CANCEL')
            attribution.append((level, f'逐笔撤销本组 {len(batch)} 笔成交'))
            gates.append('COLLECTIVE_INSTRUCTION')
            return True
        if field == 'settle_done':
            field = 'settlement_raw'
        changes = _collective_deal_changes(state, message, batch, field, value, issues)
        if not changes:
            return reject('DEAL_AMEND_TARGET_CONFLICT')
        for deal, terms, proof in changes:
            if _apply_deal_amendment(state, deal, message, amendment_results, attribution_level=level,
                                     product_evidence=proof, **terms):
                deal_results.append(copy.deepcopy(deal))
                current_items.append(copy.deepcopy(deal))
            _link_message_entity(state, mid, deal['deal_id'])
            if deal.get('inquiry_id'):
                target_ids.append(deal['inquiry_id'])
        intents.append('DEAL_AMEND' if deal_results else 'CHAT')
        if deal_results:
            state['sources'][mid]['group_revision_ids'] = [d['deal_id'] for d in deal_results]
        attribution.append((level, f'核对本组 {len(batch)} 笔成交，沿用原编号，修改 {len(deal_results)} 笔'))
    else:
        speaker = 'our' if sent else 'counter'
        prefix = 'counter_' if sent else ''
        if any(_is_focus_closed(state, q) or not _inquiry_on_message_day(state, q, message)
               or (not sent and q.get('counterparty_sender_id') and q['counterparty_sender_id'] != message.get('sender_id'))
               for q in batch):
            return reject()
        if field == 'cancel':
            if not _withdraw_matched_before_cancel(state, batch, mid, deal_results):
                return reject('DEAL_VOLUME_CONFLICT')
            for q in batch:
                q.update(status='cancelled', version=q['version'] + 1, updated_message_id=mid)
                if state.get('focus_inquiry_id') == q['inquiry_id']:
                    _set_focus(state, None)
                target_ids.append(q['inquiry_id'])
                _link_message_entity(state, mid, q['inquiry_id'])
                for quote in state.get('quotes', ()):
                    if quote.get('status') == 'active' and quote['quote_id'] in (q.get('related_quote_ids') or ()):
                        _cancel_active_quote(state, quote, mid, quote_results if quote_results is not None else [],
                                             target_quote_ids)
                current_items.append(copy.deepcopy(q))
            state['recent_batch_inquiry_ids'] = []
            intents.append('CANCEL')
            attribution.append((level, f'逐笔撤销本组 {len(batch)} 笔在谈询价'))
        elif field in ('done', 'settle_done', 'accept'):
            side = None
            if field == 'accept' and value:
                buy = not re.match('给你|gvn|given', value, re.I)
                side = 'bid' if buy == sent else 'ofr'
            if any(q.get('last_proposer') != ('counter' if sent else 'our') or q.get('has_pending_ask')
                   or q['fields'].get('our_direction') not in ('bid', 'ofr')
                   or (side and side != q['fields']['our_direction'])
                   or q['fields'].get('our_direction_source') == 'default_bid'
                   or not any(q['fields'].get(prefix + key) is not None for key in _OFFER_PRICE_KEYS)
                   for q in batch):
                return reject()
            for q in batch:
                f = q['fields']
                proposal = copy.deepcopy(f)
                if field == 'settle_done':
                    f['settlement_raw'] = value
                    enrich_delivery_date_fields(f, message.get('message_time'))
                _align_oral_done(state, q, sent, None)
                if field == 'accept':
                    q.update(status='matched', last_proposer=speaker)
                else:
                    _emit_oral_done_deal(state, q, state['bond_anchors'].get(_field_anchor_key(state, f)), message,
                                         deal_results, current_items, raw, proposal=proposal)
                q.pop('has_pending_ask', None)
                q['updated_message_id'] = mid
                q['updated_turn_seq'] = state['turn_seq']
                q['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time'))
                q['version'] += 1
                q['source_message_ids'].append(mid)
                _enrich_inquiry_bid_ofr_highlight(q)
                current_items.append(copy.deepcopy(q))
                target_ids.append(q['inquiry_id'])
                _link_message_entity(state, mid, q['inquiry_id'])
            state['recent_batch_inquiry_ids'] = list(target_ids) if field == 'accept' else []
            if field == 'accept':
                _set_focus(state, target_ids[-1])
            intents.append('MATCH_CONFIRM')
            attribution.append((level, f'逐笔确认本组 {len(batch)} 笔询价'))
        elif field in ('settlement_raw', 'volume_wan', 'exercise_flag'):
            if not value:
                return reject()
            key = 'counter_volume_wan' if field == 'volume_wan' and not sent else field
            for q in batch:
                target_ids.append(q['inquiry_id'])
                _link_message_entity(state, mid, q['inquiry_id'])
                if _revise_order_term(state, message, q, key, value, level, amendment_results):
                    current_items.append(copy.deepcopy(q))
            intents.append('MODIFY' if current_items else 'CHAT')
            attribution.append((level, f'处理本组 {len(batch)} 笔在谈询价，不新增成交'))
        else:
            return reject()
    gates.append('COLLECTIVE_INSTRUCTION')
    return True


def _pending_batch(state: dict, refs: set[str], referenced: bool) -> list[dict]:
    """只有同一批仍未结案且未被新业务打断的询价，才能共享无指向的确认。"""
    ids = set(state.get('recent_batch_inquiry_ids') or [])
    if len(ids) < 2:
        return []
    group = [
        i for i in state['inquiries']
        if i['inquiry_id'] in ids and not _is_focus_closed(state, i) and i.get('status') == 'matched'
    ]
    if referenced:
        return [i for i in group if _lot_is_referenced(i, refs)]
    if len(group) < 2 or state.get('focus_inquiry_id') not in ids:
        return []
    latest = max(int(i.get('updated_turn_seq') or 0) for i in state['inquiries'])
    if any(i.get('updated_turn_seq') != latest for i in group):
        return []
    if latest <= int(state.get('last_closed_turn_seq') or 0) or latest < int(state.get('focus_quote_turn') or 0):
        return []
    return group


def _short_quote_lots(text: str) -> tuple[list[tuple[str, dict]], set[str]]:
    """只预识别同一条消息中逐行点券、方向明确且价量齐全的独立报价。"""
    quotes: list[tuple[str, dict]] = []
    seen: set[str] = set()
    repeated: set[str] = set()
    if '\n' not in text:
        return quotes, repeated
    for line in text.splitlines():
        if not _EXPLICIT_QUOTE_DIR_RE.search(line) or _LOT_ACTION_RE.search(line):
            continue
        if QUESTION_MARKER_RE.search(line) or CONDITIONAL_RE.search(line):
            continue
        q, tail = _parse_single_quote_segment(line, assume_market=True)
        if not q or tail or q.get('quote_side') not in ('bid', 'ofr') or not q.get('volume_wan'):
            continue
        if all(q.get(k) is None for k in ('yield_pct', 'net_price', 'full_price')):
            continue
        key = _bond_key(q.get('bond_code'), q.get('bond_name'))
        if key == 'UNKNOWN':
            continue
        if key in seen:
            repeated.add(key)
        seen.add(key)
        quotes.append((line, q))
    return quotes, repeated


_LOT_ACTION_RE = re.compile(
    r'改|更正|调整|换成|撤|取消|作废|不给|给你|给我|你\s*(?:bid|ofr)|成交|拍板|不要|不出|不收'
    r'|(?<![a-z])(?:ref|done|tkn|gvn)(?![a-z])', re.I,
)


def _lot_anchor(anchor: dict, quote: dict) -> dict:
    """同券只共享标的属性，价量和关联编号按选中的那一档读取。"""
    qf = _quote_fields_for_inquiry(quote)
    return {
        **anchor,
        **{k: qf.get(k) for k in ('bid_yield_pct', 'ofr_yield_pct', 'bid_volume_wan', 'ofr_volume_wan', 'net_price', 'full_price')},
        'last_quote_id': quote['quote_id'],
        'book_source': quote.get('message_direction'),
        'last_yield_pct': qf.get('yield_pct'),
        'latest_quote_yield_pct': qf.get('yield_pct'),
        'latest_quote_bid_pct': qf.get('bid_yield_pct'),
        'latest_quote_ofr_pct': qf.get('ofr_yield_pct'),
    }


def _ticket_inquiry_price_matches(fields, prices):
    """回单可补缺价。已有同型价格须由同一侧完整命中，不跨侧拼接或绕过冲突。"""
    common = [(key, price) for key, price in zip(_OFFER_PRICE_KEYS, prices)
              if price is not None and (fields.get(key) is not None or fields.get('counter_' + key) is not None)]
    return bool(common) and any(
        all(_num_close(fields.get(prefix + key), price) for key, price in common)
        for prefix in ('', 'counter_')
    )


def _inquiry_lot(candidates, refs, side, prices, volume, *, counter=False, ticket=False):
    """同券先按引用限域，再用方向、价格和明确报量消歧。数量只作同档证据。"""
    if refs:
        candidates = [i for i in candidates if _lot_is_referenced(i, refs)]
        if len(candidates) == 1 and not ticket:
            return candidates[0]
    if side:
        candidates = [i for i in candidates if i['fields'].get('our_direction') == side]
    has_price = any(p is not None for p in prices)
    if has_price:
        keys = ('yield_pct', 'net_price', 'full_price')
        def price_matches(i):
            f = i['fields']
            if ticket:
                return _ticket_inquiry_price_matches(f, prices)
            prefix = 'counter_' if counter or all(f.get(k) is None for k in keys) else ''
            return all(p is None or _num_close(f.get(prefix + k), p) for k, p in zip(keys, prices))
        candidates = [i for i in candidates if price_matches(i)]
    if volume is not None:
        def amount(i):
            f = i['fields']
            if ticket and f.get('volume_wan') is None:
                return f.get('counter_volume_wan')
            return f.get('counter_volume_wan' if counter else 'volume_wan')
        exact = [i for i in candidates if _num_close(amount(i), volume)]
        if exact:
            candidates = exact
    return candidates[0] if len(candidates) == 1 else None


def _deal_term_followup(state, message, text):
    """同人紧接唯一成交复述原量，或为缺量的口头成交补量、清算。只记录线索，正式回单才核量。"""
    mids = state.get('seen_message_ids') or []
    if len(mids) < 2 or message.get('conversation_type') == 'group' or state['sources'][mids[-1]].get('has_reference'):
        return None
    prior = state['sources'].get(mids[-2]) or {}
    pending = prior.get('pending_ticket_terms') or {}
    did = prior.get('single_trade_id') or pending.get('deal_id')
    if not did or prior.get('message_direction') != message.get('message_direction'):
        return None
    token = _ack_core(text).strip(' ,，。!！~～')
    deal = _deal_by_id(state, did)
    if (not deal or not _deal_on_message_day(state, deal, message)
            or not _same_recent_dialog(prior, message)):
        return None
    gap = _message_epoch_hours(message['message_time']) - _message_epoch_hours(prior['message_time'])
    if round(gap * 3600, 6) > 10:
        return None
    f = deal['fields']
    # 量与清算常连续补发。没有改口动作时仅展示所属成交，不覆盖已确认的事实。
    terms = SETTLEMENT_TOKEN_RE.search(token) or SETTLEMENT_DATE_TOKEN_RE.search(token)
    if terms:
        rest = (token[:terms.start()] + ' ' + token[terms.end():]).strip(' ，,。!！')
        if rest and re.fullmatch(rf'(?:量|面值|面额)?\s*{_SPOT_SIZE_EXPR}', rest, re.I):
            count = parse_amount_expression(re.sub(r'^(?:量|面值|面额)\s*','',rest),domain='spot')[0]
            if count:
                return did,'DEAL_TERMS_REVIEW','收到数量与清算，缺少明确改口，沿用原成交要素'
    quantity = parse_single_volume(token) if re.fullmatch(
        r'(?:[1-9]\d{3,5}|\d+(?:\.\d+)?\s*(?:kw?|ed?|w|千万|亿元?|万元?))', token, re.I,
    ) else None
    repeated = quantity and _num_close(quantity, f.get('volume_wan'), tol=0)
    missing_size = (deal.get('status') == 'matched' and deal.get('confirmation_stage') == 'oral_done'
                    and f.get('volume_wan') is None)
    if quantity and 'volume_wan' not in pending and (repeated or missing_size):
        supplement = {'volume_wan': quantity}
    elif (quantity and f.get('volume_wan') and not repeated and _EXPLICIT_VOL_UNIT_RE.search(token)
          and not state.get('focus_inquiry_id')):
        return did,'DEAL_TERMS_REVIEW','所报量与原成交量不同，未授权修改原量'
    elif ('+' in token and _EXPLICIT_VOL_UNIT_RE.search(token) and not state.get('focus_inquiry_id')
          and re.fullmatch(r'[\d.,，＋+万千亿kwe元\s]+',token,re.I)):
        return did,'DEAL_TERMS_REVIEW','成交后分项合计待核，未授权修改原量'
    elif 'settlement_raw' not in pending and (
            SETTLEMENT_DATE_TOKEN_RE.fullmatch(token) or SETTLEMENT_TOKEN_RE.fullmatch(token)):
        supplement = {'settlement_raw': token}
    else:
        return None
    state['sources'][mids[-1]].update(
        pending_ticket_terms={**pending, 'deal_id': did, **supplement}, dialog_signature=prior['dialog_signature'])
    if repeated:
        return did, 'DEAL_VOLUME_ECHO', '复述原数量，未改量或重复核销'
    return did, 'PENDING_TICKET_TERMS', '收到补量或清算线索，等正式回单核对，未改在谈询价'


def _continues_size_reply(state, message, mid, start, end):
    """对方连续分句时，仅允许同人紧接的一条衔接语。问句、撤销、改口、其他标的均打断。"""
    lead = state['sources'].get(mid) or {}
    when = _message_epoch_hours(lead.get('message_time'))
    if (when is None or not start <= when <= end or round((end - when) * 3600, 6) > 10
            or not _same_recent_dialog(lead, message)
            or lead.get('message_direction') != 'received' or not lead.get('sender_id')
            or lead['sender_id'] != message.get('sender_id') or lead.get('has_reference')
            or lead.get('withdrawn') or state['message_quote_links'].get(mid)):
        return False
    text = _strip_confirm_decor(_ack_core(lead.get('raw_text') or ''))
    # 只接受完整的可供量引导语，避免「卖完了」「今天有事」等因单个动词误命中。
    if (not text or len(text) > 12 or _is_pure_ack(text) or _is_partial_element_ack(text)
            or _classify_speech_act(text, False)[0] or _source_bond_keys(state, mid, lead)):
        return False
    return bool(re.fullmatch(
        r'(?:我|我们|他|对方|客户)?(?:这边|那边|这里|手里)?'
        r'(?:现在|目前|最多|大概|大约|那|但|但是)?(?:还|只|就|再|也|都|才|先)?(?:能|可以|可)?'
        r'(?:(?:有|出|卖|给|供|剩|余)(?:到|点|一些|一点|量|数量|规模|额度|的量)?'
        r'|数量|规模|额度|合计|一共|总共|最多)(?:是|有|为|了|的|吧|啊|哈|呀)?[：:]?', text,
    ))


def _counter_accepts_quoted_size(state, message, inquiry, fields, quantity):
    """对方复述本方挂单后明确要其中一部分。只补协商价，不制造新的买卖盘口或成交。"""
    text = _strip_confirm_decor(message.get('raw_text') or '')
    our = fields.get('our_direction')
    opposite = {'bid': 'ofr', 'ofr': 'bid'}.get(our)
    if (not opposite or message.get('message_direction') != 'received' or message.get('conversation_type') == 'group'
            or _our_deal_word_direction(text) != opposite or not re.search(r'\d', text)
            or re.search(r'不|没|别|若|问|吗|么|[?？\n]', text) or CONDITIONAL_RE.search(text) or _is_trial_price(text)
            or not inquiry.get('created_by_our') or inquiry.get('has_pending_ask')
            or fields.get('our_direction_source') == 'default_bid' or _is_focus_closed(state, inquiry)
            or inquiry.get('status') not in ('inquiring', 'negotiating')
            or not fields.get('yield_pct') or not 0 < quantity <= (fields.get('volume_wan') or 0)
            or fields.get('filled_volume_wan') or fields.get('net_price') is not None or fields.get('full_price') is not None
            or any(fields.get('counter_' + k) is not None for k in _OFFER_PRICE_KEYS)):
        return False
    qid = fields.get('counter_market_quote_id')
    mids = state.get('seen_message_ids') or []
    if (len(mids) < 2 or fields.get('counter_market_source_message_id') != mids[-2]
            or not qid or qid not in (inquiry.get('related_quote_ids') or ()) or qid in _closed_quote_ids(state)
            or fields.get('counter_market_quote_side') != our
            or not _num_close(fields['yield_pct'], fields.get('counter_market_' + our + '_yield_pct'))
            or not _num_close(quantity, fields.get('counter_market_' + our + '_volume_wan'))):
        return False
    previous = (state.get('sources') or {}).get(mids[-2]) or {}
    posted = _message_epoch_hours(previous.get('message_time'))
    now = _message_epoch_hours(message.get('message_time'))
    if (previous.get('message_direction') != 'received' or previous.get('sender_id') != message.get('sender_id')
            or previous.get('withdrawn') or _business_date(previous) != _business_date(message)
            or posted is None or now is None or not 0 <= now - posted <= 300/3600):
        return False
    return not any(other is not inquiry and not _is_focus_closed(state, other)
                   and _inquiry_matches_bond(other, fields.get('bond_code'), fields.get('bond_name'), fields.get('market'))
                   for other in _active_inquiries(state))


def _recent_negotiation_reply(state, inquiry):
    focus = state.get('conversation_focus') or {}
    if focus and (focus.get('stage')!='inquiry' or focus.get('ids')!=[inquiry['inquiry_id']]):
        return False
    last = (state.get('seen_message_ids') or [])[-3:-1]
    iid = inquiry.get('updated_message_id')
    if not last or iid not in last:
        return False
    if iid!=last[-1]:
        step = state['sources'].get(last[-1]) or {}
        if not _is_pure_ack(step.get('raw_text') or '') or step.get('withdrawn'):
            return False
    return not any(other is not inquiry and not _is_focus_closed(state,other)
                   and _matches_anchor(other,inquiry['fields']) for other in _active_inquiries(state))


_RELAYED_SIZE = re.compile(r'^(?:他(?:们)?|客户|对方)(?:那边|这边|手上)?(?=(?:目前|就|仅|只|还|最多))')


def _price_for_counter_size(state, message, inquiry, fields, raw_volume):
    """只把本笔刚报的收益率用于对方纯补量的议价展示，不确认成交或填正式行情。"""
    if message.get('message_direction')!='received' or not raw_volume or message.get('conversation_type')=='group':
        return None
    raw = _strip_confirm_decor(_ack_core(message.get('raw_text', '')))
    if raw != raw_volume:
        # 只接受对当前询价的陈述性单一补量。让价格与报量分别保留自己的证据，
        # 不使数量上限或复述变成成交授权。
        ref = (state.get('sources') or {}).get(inquiry.get('updated_message_id')) or {}
        relay = _RELAYED_SIZE.match(raw)
        if relay:
            # 转述只接受本轮本方挂量以内的明确可供量，不能从别家、已成交或待询记录承价。
            size = parse_single_volume(raw_volume)
            if (not size or size>(fields.get('volume_wan') or 0) or inquiry.get('has_pending_ask')
                    or inquiry.get('counterparty_sender_id') not in (None,message.get('sender_id'))):
                return None
            raw = raw[relay.end():]
        if (state.get('focus_inquiry_id')!=inquiry['inquiry_id'] or inquiry.get('source_withdrawn')
                or not inquiry.get('created_by_our') or inquiry.get('last_proposer')!='our'
                or _is_focus_closed(state,inquiry) or fields.get('our_direction_source')=='default_bid'
                or fields.get('our_direction') not in ('bid','ofr') or not fields.get('yield_pct')
                or fields.get('filled_volume_wan') or inquiry.get('firm_counter_yield_pct') is not None
                or any(fields.get(k) is not None for k in (
                    'counter_yield_pct','counter_net_price','counter_full_price','net_price','full_price'))
                or ref.get('message_direction')!='sent' or ref.get('withdrawn') or ref.get('reference_price_only')
                or not _same_recent_dialog(ref,message) or not _recent_negotiation_reply(state,inquiry)
                or CONDITIONAL_RE.search(raw) or ACK_CTX_NEGATION_RE.search(raw) or QUESTION_MARKER_RE.search(raw)
                or not re.fullmatch(
                    r'(?:这笔|这只|这个|那笔|这边|单笔|量|数量|可以|有(?:一个|个|一笔)?|一笔|一共|总共|共|合计|全部|全|都|就|给|您|老板|最多|能|先|只|仅|剩(?:下|个)?|还|暂时|目前|手上|做|出|[，,：: ]){0,8}'
                    + re.escape(raw_volume) + r'(?:吧|哈|哦|呢|的量?|整|一笔|都行|可以|先|给你|给您|出|做|可|了|左右|[，,。!！~～ ]){0,5}',raw,re.I)):
            return None
        return fields['yield_pct']
    iid = inquiry['inquiry_id']
    if (state.get('focus_inquiry_id') != iid or not inquiry.get('created_by_our')
            or inquiry.get('status') != 'inquiring' or inquiry.get('last_proposer') != 'our'
            or inquiry.get('has_pending_ask') or inquiry.get('related_quote_ids')
            or inquiry.get('firm_counter_yield_pct') is not None or _is_focus_closed(state, inquiry)
            or fields.get('filled_volume_wan') or not (fields.get('bond_code') or fields.get('bond_name'))
            or fields.get('our_price_form') != '收益率' or fields.get('yield_pct') is None
            or any(fields.get(k) is not None for k in (
                'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan',
                'volume_wan', 'net_price', 'full_price', 'counter_market_prices', *COUNTER_MARKET_FIELDS,
            ))):
        return None
    if ((not _im_parties(message) and message.get('counterparty_name') != fields.get('counterparty_institution_raw'))
            or str(message.get('source_account_id') or 'huaxia-spot-default') != state.get('source_account_id')
            or any(other is not inquiry and _inquiry_matches_bond(other, fields.get('bond_code'), fields.get('bond_name'))
                   and not _is_focus_closed(state, other) for other in _active_inquiries(state))):
        return None
    mid = inquiry.get('updated_message_id')
    recent = state.get('seen_message_ids') or []
    sources = state.get('sources') or {}
    prior = sources.get(mid) or {}
    if (mid not in recent[-3:-1] or prior.get('message_direction') != 'sent'
            or prior.get('withdrawn') or prior.get('reference_price_only') or prior.get('has_reference')
            or state.get('message_quote_links', {}).get(mid) != [iid]):
        return None
    start = _message_epoch_hours(prior.get('message_time'))
    end = _message_epoch_hours(message.get('message_time'))
    # 纯量没有明示价格和方向，只认五分钟内的直接答复，且不能跨日。
    if not _same_recent_dialog(prior, message):
        return None
    text = _ack_core(prior.get('raw_text') or '')
    if (fields.get('our_direction') not in ('bid', 'ofr')
            or _detect_direction(text, 'sent')[0] != fields.get('our_direction') or _is_trial_price(text)
            or ACK_CTX_NEGATION_RE.search(text) or CONDITIONAL_RE.search(text)
            or not any(_num_close(t, fields['yield_pct']) for t in re.findall(r'(?<![\d.])\d{1,2}\.\d+(?![\d.])', text))):
        return None
    if recent[-2] != mid and not _continues_size_reply(state, message, recent[-2], start, end):
        return None
    return fields['yield_pct']


def _market_observation(state, message, order, side, rate):
    """本方转述在谈券的对侧市场变动，只作参考，不能反转原询价或代替对手报盘。"""
    if (not order or not rate or message.get('message_direction') != 'sent'
            or message.get('conversation_type') == 'group' or _is_focus_closed(state, order)
            or not order.get('our_participated') or not _inquiry_on_message_day(state, order, message)
            or not re.fullmatch(r'(?:ofr|offer|bid)\s*(?:到|在)?\s*\d{2,4}(?:了|啦|咯)[啊哈呀!！~～。]*',
                                _ack_core(message.get('raw_text') or ''), re.I)):
        return False
    f = order['fields']
    qid = f.get('counter_market_quote_id')
    return bool(side in ('ofr', 'bid') and f.get('our_direction') == {'ofr': 'bid', 'bid': 'ofr'}[side]
                and f.get('our_direction_source') != 'default_bid' and f.get('counter_yield_pct') is not None
                and qid and qid in (order.get('related_quote_ids') or ()) and qid not in _closed_quote_ids(state)
                and f.get('counter_market_' + side + '_yield_pct') is not None)


def _reaffirmed_rate(state, message, order, tokens, anchor):
    """首个价还在问，次价明确报出并与前述同一只券的对侧行情吻合时，以次价为准。"""
    if (not order or len(tokens) != 2 or message.get('message_direction') != 'received'
            or message.get('conversation_type') == 'group' or _is_focus_closed(state, order)):
        return False
    txt = _ack_core(message.get('raw_text') or '')
    if (not re.fullmatch(r'[^\d\n]{0,10}(?:问|试|谈)[^\d\n]{0,8}\d{2,4}[\s,，。;；\u4e00-\u9fff]{1,10}'
                         r'\d{2,4}[^\d\n]{0,6}', txt)
            or re.search(r'不|没|要是|如果|还能|可能|或者|还是|估值|参考|净价|全价|万|亿|元|[kKwW]|利差', txt)
            or QUESTION_MARKER_RE.search(txt) or not re.search(r'了|现在|只能|确定|在报', txt)):
        return False
    second = resolve_shorthand_yield(tokens[1], anchor, max_bp_diff=18)
    for mid in reversed(state['seen_message_ids'][-6:-1]):
        src = state['sources'].get(mid) or {}
        note = src.get('observed_market')
        if note:
            return bool(note['inquiry_id'] == order['inquiry_id'] and _same_recent_dialog(src, message)
                        and note['yield_pct'] == second and note['side'] != order['fields'].get('our_direction'))
        if src.get('ignored_reason') or src.get('withdrawn') or state['message_quote_links'].get(mid):
            break
    return False


def _linked_price_reply(state, message, line, active, volume_reply):
    mids = state['seen_message_ids']
    if len(mids) < 2:
        return None
    source = state['sources'].get(mids[-2]) or {}
    if source.get('message_direction') != 'received' or not _same_recent_dialog(source, message):
        return None
    if volume_reply and message.get('message_direction') == 'received':
        iid = source.get('reaffirmed_inquiry_id')
        if iid and not (_detect_direction(line, 'received')[0] or ACK_CTX_NEGATION_RE.search(line)
                        or QUESTION_MARKER_RE.search(line) or CONDITIONAL_RE.search(line)):
            return next((i for i in active if i['inquiry_id'] == iid and i.get('updated_message_id') == mids[-2]
                         and not _is_focus_closed(state, i)), None)
    return None


def _priced_take_question(text):
    """只识别独立的带价点券问句。金额、条件、转发与其他券分别走原路径。"""
    if '点' not in text:
        return None
    core = _strip_confirm_decor(_ack_core(text)).strip('?？')
    address = r'(?:老板|老师|经理|领导|老哥|大哥|大姐|哥|姐|总|亲)'
    core = re.sub(r'^' + address + r'[\s,，]*|[\s,，?？]*' + address + r'[啊呀哈]*$', '', core).strip()
    m = re.fullmatch(r'(\d{2,4}|\d+\.\d+)%?\s*(可以|能|可否|能否|能不能|可不可以)?\s*点(吗|么|嘛|不|不点)?[啊呀哈]*', core)
    if m and (m[3] or m[2] in ('可否', '能否', '能不能', '可不可以') or re.search(r'[?？]', text)):
        return m[1]
    return None


def _priced_take_candidate(state, message, token):
    """在提问当轮锁定唯一对手卖盘，未匹配也留痕，禁止应答退回另一只待问券。"""
    matches = []
    for order in _active_inquiries(state):
        f = order['fields']
        rate = f.get('counter_yield_pct')
        if (not rate or f.get('our_direction') != 'bid' or _is_focus_closed(state, order)
                or f.get('our_direction_source') == 'default_bid'
                or not _num_close(order.get('firm_counter_yield_pct'), rate)
                or (order.get('counterparty_sender_id') and order['counterparty_sender_id'] != message.get('sender_id'))
                or not _inquiry_on_message_day(state, order, message)):
            continue
        asked = float(token) if '.' in token else resolve_shorthand_yield(token, rate)
        if _num_close(asked, rate):
            matches.append(order)
    if len(matches) == 1:
        order = matches[0]
        prior = state['sources'].get(order.get('updated_message_id')) or {}
        when = _message_epoch_hours(prior.get('message_time'))
        now = _message_epoch_hours(message.get('message_time'))
        if (when is not None and now is not None and 0 <= round((now - when) * 3600, 6) <= 300
                and order.get('last_proposer') == 'counter'
                and prior.get('message_direction') == 'received' and not prior.get('withdrawn')
                and prior.get('sender_id') == message.get('sender_id') and order['fields'].get('counter_volume_wan')):
            return order
    return None


def _priced_take_context(state):
    """最近一条有效上文。明确的其他业务、条件、话题切换都终止这次点券。"""
    for mid in reversed(state['seen_message_ids'][:-1]):
        src = state['sources'].get(mid) or {}
        if not src or src.get('ignored_reason') or src.get('withdrawn'):
            break
        if any(src.get(k) for k in ('priced_take_request', 'priced_take_confirmed', 'priced_take_blocked')):
            return src
        if src.get('priced_take_transparent'):
            continue
        raw = src.get('raw_text') or ''
        if src.get('has_reference') or not (_is_consider_request(raw) or _is_decor_only(raw)):
            break
    return {}


def _immediate_offer(state, message):
    """无引用的成交确认紧接异方完整单笔报价时，不能由更早的待问异券截走。"""
    mids = state['seen_message_ids']
    if len(mids) < 2 or not any(i.get('has_pending_ask') and not _is_focus_closed(state, i)
                               for i in _active_inquiries(state)):
        return None
    mid = mids[-2]
    src = state['sources'].get(mid) or {}
    if (not src or src.get('withdrawn') or src.get('ignored_reason') or src.get('has_reference')
            or src.get('message_direction') == message.get('message_direction')
            or _business_date(src) != _business_date(message)):
        return None
    t, now = _message_epoch_hours(src.get('message_time')), _message_epoch_hours(message.get('message_time'))
    if t is None or now is None or not 0 <= round((now - t) * 3600, 6) <= 300:
        return None
    text = _ack_core(src.get('raw_text') or '')
    if (QUESTION_MARKER_RE.search(text) or CONDITIONAL_RE.search(text)
            or ACK_CTX_NEGATION_RE.search(text) or _is_trial_price(text)):
        return None
    hits = [i for i in _active_inquiries(state) if i.get('updated_message_id') == mid
            and not _is_focus_closed(state, i)]
    if len(hits) != 1 or hits[0].get('has_pending_ask'):
        return None
    order = hits[0]
    fields = order['fields']
    own = src.get('message_direction') == 'sent'
    prefix = '' if own else 'counter_'
    if (not _indistinguishable_offer(state, order, is_sent=not own)
            and order.get('last_proposer') == ('our' if own else 'counter')
            and (order.get('created_message_id') == mid or order.get('status') == 'matched')
            and fields.get('our_direction') in ('bid', 'ofr') and fields.get('our_direction_source') != 'default_bid'
            and fields.get(prefix + 'volume_wan')
            and any(fields.get(prefix + k) is not None for k in _OFFER_PRICE_KEYS)):
        return order
    return None


_TAKE_WITH_SIZE = re.compile(
    rf'^(?:那|好的?[,， ]*)?(?:我(?:们)?)?(?:可以)?(?:点|给我|要|收|拿)(?:个)?\s*(?P<amount>{_REF_SIZE})?'
    r'(?:了|吧|哈|一下|下|可以)?$',
    re.I,
)


def _process_utterance_text(
    state: dict,
    text: str,
    message: dict,
    *,
    quote_results: list[dict],
    amendment_results: list[dict],
    deal_results: list[dict] | None = None,
    fuzzy_results: list[dict] | None = None,
    current_items: list[dict],
    shorthands: list[dict],
    intents: list[str],
    issues: list[dict],
    attribution_records: list[tuple[str, str]],
    target_inquiry_ids: list[str],
    target_quote_ids: list[str],
    target_fuzzy_inquiry_ids: list[str] | None = None,
    same_message_quote: dict | None = None,
    same_message_anchor: dict | None = None,
    lot_bonds: set[str] | None = None,
    reference: dict | None = None,
    gate_reasons: list[str] | None = None,
    notices: list[dict] | None = None,
    report_ctx: _ReportCtx | None = None,
    hints: dict | None = None,
    identity_profile: dict | None = None,
) -> None:
    """解析口语询价、议价对峙、非标数字改价改量、户名分配、口头成交及撤单指令。"""
    mid = message['message_id']
    identity_profile = identity_profile or extract_identity_profile(message, state)
    base_direction = message.get('message_direction') or 'received'
    direction = base_direction
    is_sent = (direction == 'sent')
    if gate_reasons is None:
        gate_reasons = []
    rep = report_ctx
    speech_act_hints: dict[str, dict] = {}
    if isinstance(hints, dict):
        for sh_item in sorted(hints.get('speech_acts') or [], key=lambda x: str((x or {}).get('source_patch_id') or '')):
            if isinstance(sh_item, dict) and sh_item.get('segment_id'):
                speech_act_hints[str(sh_item['segment_id'])] = sh_item
    ref_bkeys = _reference_bond_keys(state, reference)
    refs = _lot_reference_ids(message, reference)
    referenced = bool(refs or (reference or {}).get('has_reference'))

    def hold_account(account, scope='single'):
        """户名留在本轮待核，不能把范围不明的分配写入下一轮会话账本。"""
        if notices is not None:
            notices.append({'code': 'UNASSIGNED_ACCOUNT', 'our_account_raw': account, 'scope': scope})
        issues.append({'message_id': mid, 'code': 'UNASSIGNED_ACCOUNT'})
        gate_reasons.append('UNASSIGNED_ACCOUNT')
        intents.append('SUPPLEMENT')
        attribution_records.append(('UNRESOLVED', '本方户名归属不唯一，未写入询价和成交'))

    def reject_confirmation(inquiry, amount, numeric_text, *, unqualified=False, partial=False, book_limit=None, unpriced_done=False):
        """口头确认、带券成交尾和带量拍板都在写入之前执行同一组约束。"""
        code = None
        if unpriced_done and inquiry:
            f = inquiry['fields']
            if (f.get('our_direction') not in ('bid', 'ofr') or f.get('our_direction_source') == 'default_bid'
                    or f.get('invalid_volume')):
                code = 'DEAL_TERMS_UNRESOLVED'
            # 只接受当前询价仍有效的报价来源。单独补量不能用其他档位或已撤回的报价自证。
            sources = state['sources']
            latest = sources.get(inquiry.get('updated_message_id')) or {}
            qid = f.get('counter_market_quote_id')
            market = next((q for q in reversed(state['quotes']) if q['quote_id'] == qid), None) if qid else None
            origin = (market or {}).get('fields', {}).get('echo_of_message_id')
            if (latest.get('withdrawn') or latest.get('invalid_terms') or inquiry.get('source_withdrawn')
                    or (latest.get('sender_id') and message.get('sender_id')
                        and latest.get('message_direction') == message.get('message_direction')
                        and latest['sender_id'] != message['sender_id'])
                    or (refs and not refs.intersection((inquiry['inquiry_id'], inquiry.get('business_quote_id'), qid)))
                    or (origin and (market.get('status') != 'active' or inquiry.get('has_pending_ask')
                                    or f.get('counter_market_source_message_id') != market.get('updated_message_id')
                                    or inquiry.get('source_quote_version') not in (None, market.get('version'))
                                    or any((sources.get(k) or {}).get('withdrawn')
                                           for k in (origin, market.get('updated_message_id')))))):
                code = 'REFERENCE_TARGET_CONFLICT'
        echo = inquiry and _active_echo_terms(state, inquiry)
        if (code is None and unpriced_done and inquiry
                and inquiry.get('last_proposer') == ('our' if is_sent else 'counter')):
            f = inquiry['fields']
            speaker, opposite = ('', 'counter_') if is_sent else ('counter_', '')
            # 最近同侧明确报了价量，双方均有可承接的提议。单报小量、转述承价和询问均不具备这一资格。
            two_offers = (inquiry['inquiry_id'] in (latest.get('priced_size_ids') or ())
                          and not inquiry.get('counter_price_basis') and not f.get('price_reference_message_id')
                          and not inquiry.get('has_pending_ask')
                          and (referenced or _recent_context_source(state, mid) is latest))
            # 方向默认值和单侧市场标记不能充当双方已经接受的价格或数量。
            if (amount is None and (f.get('our_direction') not in ('bid', 'ofr')
                                   or f.get('our_direction_source') in ('default_bid', 'counter_quote'))
                    and all(f.get(prefix + key) is None for prefix in ('', 'counter_')
                            for key in (*_OFFER_PRICE_KEYS, 'volume_wan'))):
                code = 'DEAL_TERMS_UNRESOLVED'
            elif not any(f.get(opposite + key) is not None for key in _OFFER_PRICE_KEYS):
                # 提议方在对方尚未出价前，不得自确认生成口头成交。
                gate_reasons.append('PROPOSER_SELF_ACK')
                intents.append('ACK')
                return True
            elif (inquiry.get('last_vol_proposer') == inquiry.get('last_proposer')
                  and f.get(speaker + 'volume_wan') is not None and f.get(opposite + 'volume_wan') is not None
                  and f[speaker + 'volume_wan'] < f[opposite + 'volume_wan']
                  and (inquiry.get('limited_size_offer') == inquiry.get('last_proposer')
                       or (not echo and not two_offers and (amount is None or amount > f[speaker + 'volume_wan'])))):
                # 本方或对手刚提出较小数量，自己的裸确认既不能自认，也不能恢复旧的全量。
                gate_reasons.append('PROPOSER_SELF_ACK')
                intents.append('ACK')
                return True
        if echo and not partial:
            f = inquiry['fields']
            size = f.get('volume_wan')
            requested = f['counter_volume_wan']
            if ((size is not None and requested > size + 1e-6)
                    or (amount is not None and amount > requested + 1e-6)):
                code = 'DEAL_VOLUME_CONFLICT'
        if _invalid_acceptance_size(numeric_text, amount):
            code = 'DEAL_VOLUME_CONFLICT'
            state['sources'][mid]['invalid_terms'] = True
        elif inquiry and unqualified and not referenced and _indistinguishable_offer(state, inquiry, is_sent=is_sent):
            code = 'AMBIGUOUS_INQUIRY_TARGET'
        elif amount is not None and not partial:
            limit = book_limit
            if inquiry:
                f = inquiry['fields']
                if limit is None:
                    limit = f.get('counter_volume_wan') if is_sent else f.get('volume_wan')
            if limit is not None and amount > limit + 1e-6:
                code = 'DEAL_VOLUME_CONFLICT'
        if code is None:
            return False
        if code == 'DEAL_VOLUME_CONFLICT':
            state['sources'][mid]['invalid_terms'] = True
        issue = {'message_id': mid, 'code': code}
        if code == 'DEAL_TERMS_UNRESOLVED':
            issue['reason'] = '当前询价没有可确认的价格和数量，请核对被接受的报价'
            attribution_records.append(('UNRESOLVED', issue['reason']))
        issues.append(issue)
        gate_reasons.append(code)
        if rep is not None:
            rep.gate('NO_TARGET', speech_act='PURE_CONFIRM')
        intents.append('ACK')
        return True

    s = strip_broker_decor(norm_spot_text(text)).strip()
    if not s:
        return
    if refs or (reference or {}).get('ref_message_id'):
        present = [
            x for items in ('quotes', 'inquiries', 'deals') for x in state.get(items, [])
            if any(x.get(k) in refs for k in ('inquiry_id', 'business_quote_id', 'quote_id', 'deal_id'))
        ]
        # 快照回补已在本轮前完成。结案后仍找不到被引实体时，不能仅按同券切到新单。
        lost_reply = not present and state.get('last_closed_turn_seq') and not _reply_targets_deal(state, message)
        if (present or message.get('target_quote_id') or lost_reply or not ref_bkeys) and all(
            x.get('status') in ('cancelled', 'expired', 'superseded', 'withdrawn', 'filled') for x in present
        ):
            gate_reasons.append('NO_TARGET')
            issues.append({'message_id': mid, 'code': 'AMBIGUOUS_INQUIRY_TARGET'})
            attribution_records.append(('UNRESOLVED', '指定报价已失效或不在本会话，不切换到其他档'))
            return

    # 剥离表情/图片占位符
    s_no_emoji = re.sub(r'\[/(?:face|pic)/[^\]]+\]', '', s).strip()
    if not s_no_emoji:
        if 'CHAT' not in intents:
            intents.append('CHAT')
        return

    if (not referenced and (_is_pure_ack(s_no_emoji) or re.fullmatch(
                r'(?:这笔|那笔|确认)?(?:成交|done|成了)[吧呀啦。! ]*', s_no_emoji, re.I))
            and (_recent_context_source(state, mid) or {}).get('invalid_terms')):
        issues.append({'message_id': mid, 'code': 'DEAL_TERMS_UNRESOLVED'})
        gate_reasons.append('NO_TARGET')
        state['sources'][mid]['invalid_terms'] = True
        intents.append('ACK')
        return

    # 完整换量指令先于拒绝、撤单、收益率尾数和“再来”判定。新量绝不能反向筛选目标。
    size_input, named_anchors = _quantity_view(state, s_no_emoji) if not (quote_results or deal_results) else ('', None)
    replacement = _quantity_replacement(size_input.strip())
    if not replacement and _incomplete_quantity_change(size_input):
        gate_reasons.append('NO_TARGET')
        issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
        state['sources'][mid]['invalid_terms'] = True
        intents.append('CHAT')
        return
    if replacement:
        match, old, value, parts = replacement
        def matches_addressed_bond(item):
            if named_anchors is None:
                return True
            if len(named_anchors) != 1:
                return False
            anchor = named_anchors[0]
            return _inquiry_matches_bond(item, anchor.get('bond_code'), anchor.get('bond_name'), anchor.get('market'))

        orders = [q for q in _active_inquiries(state)
                  if not _is_focus_closed(state, q) and _inquiry_on_message_day(state, q, message)
                  and matches_addressed_bond(q)
                  and (not referenced or _lot_is_referenced(q, refs))]
        if len(orders)>1 and old and not referenced:
            # 旧量用来校验同券档位。它本身不能把当前话题切换到另一只券。
            if named_anchors is None and len({_field_anchor_key(state,q['fields']) for q in orders})>1:
                focus = state.get('conversation_focus') or {}
                ids = focus.get('ids') if focus.get('stage')=='inquiry' else ()
                orders = [q for q in orders if q['inquiry_id'] in ids] if ids and len(ids)==1 else []
            field = 'volume_wan' if is_sent else 'counter_volume_wan'
            orders = [q for q in orders if _num_close(q['fields'].get(field),old)]
        deal = _unique_amend_deal(state, message)
        if deal and not matches_addressed_bond(deal):
            deal = None
        order = orders[0] if not deal and len(orders) == 1 else None
        key = 'volume_wan' if deal or is_sent else 'counter_volume_wan'
        base = (deal or order or {}).get('fields') or {}
        if (not value or not old or not _num_close(base.get(key), old)
                or (reference or {}).get('diverged') or message.get('conversation_type') == 'group'
                or (deal and not _valid_trade_size(value))
                or (not deal and (match['field'] or '').startswith('成交'))
                or (order and not is_sent and order.get('counterparty_sender_id') not in (None, message.get('sender_id')))):
            gate_reasons.append('DEAL_VOLUME_CONFLICT')
            issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
            state['sources'][mid]['invalid_terms'] = True
            intents.append('CHAT')
            return
        level = 'L2_REPLY_REFERENCE' if referenced else 'L1_EXPLICIT_BOND' if named_anchors else 'L3_UNIQUE_ACTIVE'
        if deal:
            changed = _apply_deal_amendment(state, deal, message, amendment_results,
                                            volume_wan=value, volume_parts_wan=parts,
                                            attribution_level=level)
            if changed and deal_results is not None:
                deal_results.append(copy.deepcopy(deal))
            intent, target = 'DEAL_AMEND', deal['deal_id']
        else:
            changed = _revise_order_term(state, message, order, key, value, level, amendment_results,
                                         token=match['new'].strip(), parts=parts)
            intent, target = 'MODIFY' if is_sent else 'COUNTER_QUOTE', order['inquiry_id']
            _set_focus(state, target)
            target_inquiry_ids.append(target)
        _link_message_entity(state, mid, target)
        if changed:
            current_items.append(copy.deepcopy(deal or order))
        if rep is not None:
            segment = rep.open_line(s_no_emoji)
            segment.target_refs.append(target)
            segment.add_consumed(*match.span('old'), 'hold', old)
            segment.add_consumed(*match.span('new'), 'volume', value, field=key,
                                 side='our' if is_sent else 'counter')
            if changed:
                segment.written_fields.append(key)
            rep.close_line('RESOLVED')
        attribution_records.append((level, '按唯一目标核实原量，仅修改数量'))
        intents.append(intent if changed else 'CHAT')
        gate_reasons.append('QUANTITY_REPLACEMENT')
        return

    # 价量和状态仅在异方真正答复时改变。带价问句产生的选择约束同样适用于“好”和“成交”。
    constrained = take_action = take_size = accepted_limit = None
    if (not referenced and not (quote_results or deal_results) and message.get('conversation_type') != 'group'
            and '\n' not in s_no_emoji):
        question = None if is_sent else _priced_take_question(s_no_emoji)
        if question:
            order = _priced_take_candidate(state, message, question)
            src = state['sources'][mid]
            src['priced_take_request'] = {'inquiry_id': order['inquiry_id'] if order else None,
                                          'version': order.get('version') if order else None}
            if order:
                _link_message_entity(state, mid, order['inquiry_id'])
                target_inquiry_ids.append(order['inquiry_id'])
            gate_reasons.append('QUESTION')
            intents.append('CHAT')
            attribution_records.append(('L4_PRICE_ANCHOR' if order else 'UNRESOLVED', '带价点券问句，等待本方答复'))
            return
        last = _priced_take_context(state)
        request = last.get('priced_take_request')
        confirmation = last.get('priced_take_confirmed')
        if request or confirmation or last.get('priced_take_blocked'):
            _, action, stated_size = _classify_speech_act(s_no_emoji, is_sent)
            reply = _strip_confirm_decor(s_no_emoji)
            take_action = _TAKE_WITH_SIZE.fullmatch(reply) if is_sent else None
            plain = _is_pure_ack(s_no_emoji)
            # 先约束目标，再区分承量、改量或取消。拒绝的数量不能让下一句 done 落到另一只券。
            adjust = re.fullmatch(
                r'(?:这笔|这个|本笔|刚才那笔)?\s*(?:不要了|不收了|不出了|取消|撤单|撤掉|撤销|撤了|作废|算了'
                r'|(?:数量|量|金额)?(?:改到|改成|改为|改量)\s*(?:为|成)?\s*[\d.]+[万亿千kw]*)[吧了哦呀]*',
                reply, re.I)
            invalid_size = (is_sent and not take_action and re.match(
                r'^(?:那|我们?|可以|好的?[,， ]*){0,3}(?:点|给我|要|拿|收)(?:个)?\s*[-+\d]', reply)
                and not (QUESTION_MARKER_RE.search(reply) or CONDITIONAL_RE.search(reply)))
            if action in ('B1', 'B4', 'B5') or plain or take_action or invalid_size or adjust:
                proof = request or confirmation or {}
                constrained = _inquiry_by_id(state, proof.get('inquiry_id'))
                if plain and (confirmation or (request and not is_sent)):
                    state['sources'][mid]['priced_take_transparent'] = True
                    gate_reasons.append('ACK_NO_CONTEXT')
                    intents.append('ACK')
                    return
                state['sources'][mid]['priced_take_blocked'] = True
                if (not constrained or constrained.get('version') != proof.get('version') or (request and not is_sent)
                        or not _same_recent_dialog(last, message)
                        or _is_focus_closed(state, constrained) or not _inquiry_on_message_day(state, constrained, message)):
                    issues.append({'message_id': mid, 'code': 'AMBIGUOUS_INQUIRY_TARGET'})
                    gate_reasons.append('NO_TARGET')
                    intents.append('ACK')
                    attribution_records.append(('UNRESOLVED', '上一条点券价未唯一匹配有效对手报价，不能改用其他询价'))
                    return
                reference = dict(reference or {}, confirmed_inquiry_id=constrained['inquiry_id'])
                refs = {constrained['inquiry_id']}
                accepted_limit = proof.get('accepted_volume_wan')
                if take_action and take_action['amount']:
                    take_size = parse_single_volume(take_action['amount'])
                    invalid_size = take_size is None or take_size <= 0 or take_size > constrained['fields']['counter_volume_wan']
                if invalid_size or (accepted_limit and (take_size or stated_size or 0) > accepted_limit):
                    issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
                    gate_reasons.append('NO_TARGET')
                    intents.append('ACK')
                    return
            elif not (_is_consider_request(reply) or _is_decor_only(reply)):
                state['sources'][mid]['check_take_interruption'] = True
        elif _classify_speech_act(s_no_emoji, is_sent)[1] == 'B5':
            fresh = _immediate_offer(state, message)
            if fresh:
                reference = dict(reference or {}, confirmed_inquiry_id=fresh['inquiry_id'])
                refs = {fresh['inquiry_id']}

    # 账户分配入口早于逐句解析，否定、条件或询问必须在它写入前生效。
    if ((ACCOUNT_KEYWORDS_RE.search(s_no_emoji) or re.search(r'放(?:在)?\S+\d+号', s_no_emoji))
            and (_AMEND_REFUSAL.search(s_no_emoji) or CONDITIONAL_RE.search(s_no_emoji))):
        gate_reasons.append('NEGATION')
        if rep is not None:
            rep.open_line(s_no_emoji)
            rep.gate('NEGATION', speech_act='HOLD_CHAT')
            rep.close_line('IGNORED')
        if 'CHAT' not in intents:
            intents.append('CHAT')
        return

    # 1. 处理全局多券指令：
    # 1a) "二永放西藏822，其他放耀世6" / "二永放在西藏822"
    if is_sent and re.search(r'二永\s*放(?:在)?', s_no_emoji) and not QUESTION_MARKER_RE.search(s_no_emoji):
        eryong_m = re.search(r'二永\s*放(?:在)?\s*([^\s,，。；]+)', s_no_emoji)
        other_m = re.search(r'(?:其他|其余|剩下(?:的)?(?:全部)?)\s*放(?:在)?\s*([^\s,，。；]+)', s_no_emoji)
        eryong_acc = eryong_m.group(1) if eryong_m else None
        other_acc = other_m.group(1) if other_m else None
        applied = False
        eligible = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
        if not eligible and eryong_acc:
            # 历史询价的末几张并不代表同一成交批次。品种只能限定范围，不能替多笔成交分配户名。
            deals = _live_deals(state)
            recent = state.get('turn_seq', 0) - (state.get('last_closed_turn_seq') or -99) <= 4
            batch = [d for d in deals if recent and d.get('source_message_id') == deals[-1].get('source_message_id')]
            by_category = [d for d in batch if classify_bond_category(
                d['fields'].get('bond_name'), d['fields'].get('bond_code')) == '二永']
            selected = _inquiry_by_id(state, by_category[0].get('inquiry_id')) if len(by_category) == 1 else None
            if not selected or _deal_for_inquiry(state, selected) is None or other_acc:
                hold_account(' / '.join(v for v in (eryong_acc, other_acc) if v), 'category')
                return
            eligible = [selected]
        for inq in eligible:
            cat = classify_bond_category(inq['fields'].get('bond_name'), inq['fields'].get('bond_code'))
            acc = eryong_acc if cat == '二永' else other_acc
            if acc:
                before_f = copy.deepcopy(inq['fields'])
                inq['fields']['our_account_raw'] = acc
                inq['version'] += 1
                inq['updated_message_id'] = mid
                inq['updated_turn_seq'] = state.get('turn_seq', 0)
                if mid not in inq['source_message_ids']:
                    inq['source_message_ids'].append(mid)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=inq,
                    before_fields=before_f,
                    after_fields=inq['fields'],
                    attribution_level='L1_EXPLICIT_BOND',
                    raw_tokens={'our_account_raw': (acc, None)},
                    message_id=mid,
                )
                target_inquiry_ids.append(inq['inquiry_id'])
                _link_message_entity(state, mid, inq['inquiry_id'])
                applied = True
        if applied:
            if rep is not None:
                seg_rec = rep.open_line(s_no_emoji)
                seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                seg_rec.written_fields.append('our_account_raw')
                seg_rec.target_refs.extend(target_inquiry_ids)
                if eryong_m:
                    seg_rec.add_consumed(*eryong_m.span(1), 'account', eryong_acc, field='our_account_raw', side='our')
                if other_m:
                    seg_rec.add_consumed(*other_m.span(1), 'account', other_acc, field='our_account_raw', side='our')
                rep.close_line('RESOLVED')
            intents.append('SUPPLEMENT')
            attribution_records.append(('L1_EXPLICIT_BOND', '按二永/其他品种批量分配本方产品户'))
            return

    # 1a2) S7：成交后的账户分配句（如「辽能中诚配置3号、华能瑞诚18各放5k，剩下的全部放汇鑫29」、「汇通 中信信托班公4 1KW 中诚汇鑫15 1KW」）：
    #      只补写对应成交及其询价的本方户名/分配明细，不改成交价、量、方向，不新建询价，不报 DEAL_LOCKED。
    product_change = _PRODUCT_LABEL_RE.search(s_no_emoji) and _PRODUCT_CHANGE_RE.search(s_no_emoji)
    if is_sent and not product_change and _consume_post_deal_allocation(
        state,
        message,
        s_no_emoji,
        amendment_results=amendment_results,
        current_items=current_items,
        intents=intents,
        attribution_records=attribution_records,
        target_inquiry_ids=target_inquiry_ids,
        rep=rep,
        issues=issues,
    ):
        return

    # 1b) "这几只都收了" / "这三个都点一下" / "都可以点" / "收 都给我把" / "这两个 给我吧" / "这几个也给我吧"
    sent_reference = (state.get('focus_bond_info') or {}).get('message_id') == mid
    has_formatted_quote = bool(quote_results) or same_message_quote is not None or sent_reference
    if _COLLECTIVE_PARTIAL_RE.search(re.sub(r'\s+', '', s_no_emoji)) and _COLLECTIVE_ACTION_RE.search(s_no_emoji):
        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_BATCH_TARGET'})
        gate_reasons.append('NO_TARGET')
        intents.append('CHAT')
        attribution_records.append(('UNRESOLVED', '局部例外范围不明，未修改或拍板任何标的'))
        return
    batch_take = BATCH_TAKE_RE.search(s_no_emoji) if (is_sent and message.get('conversation_type') != 'group') else None
    if batch_take and (
        QUESTION_MARKER_RE.search(s_no_emoji) or CONFIRM_NEGATION_GUARD_RE.search(s_no_emoji)
        or CONDITIONAL_RE.search(s_no_emoji)
    ):
        batch_take = None
    if batch_take:
        batch = _batch_take_targets(state, message, s_no_emoji, refs, referenced)
        # “都要”也可接受刚刚给出的单券全部数量。没有可承接批次时交给原 B1 路径。
        if not batch and _classify_speech_act(s_no_emoji, True)[1] == 'B1':
            focus = _inquiry_by_id(state, state.get('focus_inquiry_id'))
            if (focus and not _is_focus_closed(state, focus) and focus.get('last_proposer') == 'counter'
                    and focus.get('updated_turn_seq') == state['turn_seq'] - 1):
                batch_take = None
    if batch_take:
        if not _take_quote_group(state, batch, message, 'bid', current_items, target_inquiry_ids, target_quote_ids, issues):
            gate_reasons.append('NO_TARGET')
            if not issues:
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_BATCH_TARGET'})
            intents.append('ACK')
            return
        if rep is not None:
            seg_rec = rep.open_line(s_no_emoji)
            seg_rec.speech_act = 'PURE_CONFIRM'
            seg_rec.target_refs.extend(state['recent_batch_inquiry_ids'])
            seg_rec.add_consumed(*batch_take.span(), 'confirm', batch_take.group(0))
            rep.close_line('RESOLVED')
        intents.append('MATCH_CONFIRM' if ('要了' in s_no_emoji or '收了' in s_no_emoji) else 'NEW_INQUIRY')
        attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量承接上一组行情 ({len(state['recent_batch_inquiry_ids'])}笔)"))
        return

    # 1b2) 对手方发送 "all" / "全部" / "全要" / "都要" 批量拍板当前会话内我方多笔活跃询价（如 case15 Turn 4 "all"）
    m_1b2 = (
        re.fullmatch(r'(?:all|全部|全|全要|都要)\s*(?:tkn|taken|要了|收了)?\s*[!！。.~～]*', s_no_emoji, re.I)
        if (not is_sent and message.get('conversation_type') != 'group')
        else None
    )
    if m_1b2:
        counter_buy_1b2 = bool(re.search(r'全要|都要|tkn|taken|要了|收了', s_no_emoji, re.I))
        domain, group = _collective_targets(state, message, reference or {})
        cand_inqs = [
            i for i in group
            if domain == 'order' and not _is_focus_closed(state, i)
            and (not referenced or _lot_is_referenced(i, refs))
            and _inquiry_on_message_day(state, i, message)
            and (not i.get('counterparty_sender_id') or i['counterparty_sender_id'] == message.get('sender_id'))
            and i.get('last_proposer') == 'our'
            and i['fields'].get('our_direction') in ('bid', 'ofr')
            and i['fields'].get('our_direction_source') != 'default_bid'
            and (not counter_buy_1b2 or i['fields'].get('our_direction') == 'ofr')
            and (i['fields'].get('yield_pct') is not None or i['fields'].get('volume_wan') is not None)
        ]
        if cand_inqs:
            for inq in cand_inqs:
                before_all = copy.deepcopy(inq['fields'])
                inf = inq['fields']
                if inf.get('yield_pct') is not None:
                    inf['counter_yield_pct'] = inf['yield_pct']
                    inf['counter_price_form'] = inf.get('our_price_form') or '收益率'
                if inf.get('volume_wan') is not None:
                    inf['counter_volume_wan'] = inf['volume_wan']
                inq['status'] = 'matched'
                inq['last_proposer'] = 'counter'
                inq['version'] += 1
                inq['updated_message_id'] = mid
                inq['updated_turn_seq'] = state.get('turn_seq', 0)
                if mid not in inq['source_message_ids']:
                    inq['source_message_ids'].append(mid)
                _enrich_inquiry_bid_ofr_highlight(inq)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=inq,
                    before_fields=before_all,
                    after_fields=inf,
                    attribution_level='L5_TEMPORAL_FOCUS',
                    raw_tokens={},
                    message_id=mid,
                )
                current_items.append(copy.deepcopy(inq))
                target_inquiry_ids.append(inq['inquiry_id'])
                _link_message_entity(state, mid, inq['inquiry_id'])
            state['recent_batch_inquiry_ids'] = list(dict.fromkeys(target_inquiry_ids))
            if rep is not None:
                seg_rec = rep.open_line(s_no_emoji)
                seg_rec.speech_act = 'PURE_CONFIRM'
                seg_rec.target_refs.extend(target_inquiry_ids)
                seg_rec.add_consumed(0, len(s_no_emoji), 'confirm', s_no_emoji)
                rep.close_line('RESOLVED')
            intents.append('MATCH_CONFIRM')
            attribution_records.append(('L5_TEMPORAL_FOCUS', f"对手批量拍板确认全部活跃询价 ({len(cand_inqs)}笔)"))
            return

    # 1c) 多行共享方向头：如 "ofr \n25富春湾PPN001\n25民生银行二级资本债01" 或 "25南控02 (259253.SH) 32\nbid" / "23阳光人寿资本补充债01 (272380017.IB)\n41bid"
    raw_lines = [ln.strip() for ln in s_no_emoji.splitlines() if ln.strip() and not re.fullmatch(r'[~～!！。.,，]+', ln.strip())]
    joined_two_lines = False
    if len(raw_lines) == 2:
        if re.fullmatch(r'(?:bid|ofr|offer)', raw_lines[1], re.I):
            raw_lines = [raw_lines[0] + ' ' + raw_lines[1]]
            joined_two_lines = True
        elif (
            re.fullmatch(r'\d{1,4}(?:\.\d+)?%?\s*(?:bid|ofr|offer)', raw_lines[1], re.I)
            and not _bond_mention_starts(raw_lines[1], state)
        ):
            m0_spans = _bond_mention_starts(raw_lines[0], state)
            if len(m0_spans) == 1:
                rem0 = (raw_lines[0][:m0_spans[0][0]] + ' ' + raw_lines[0][m0_spans[0][1]:]).strip()
                if not re.search(r'\d|bid|ofr|offer|出|收', rem0, re.I):
                    raw_lines = [raw_lines[0] + ' ' + raw_lines[1]]
                    joined_two_lines = True
    shared_dir_header = None
    if len(raw_lines) >= 2 and re.fullmatch(r'(?:ofr|offer|bid)[:：]?', raw_lines[0], re.I):
        tok = raw_lines.pop(0).rstrip(':：').lower()
        shared_dir_header = 'ofr' if tok in ('ofr', 'offer') else 'bid'

    ack_ruling_full = _resolve_pure_ack_with_source(state, message)
    retreat = state.pop('_retreat_offer', None)
    if retreat and (retreat[0] != mid or not is_sent):
        retreat = None
    if retreat and not (retreat[1] and retreat[2]):
        gate_reasons.append('NO_TARGET')
        issues.append({'message_id': mid, 'code': 'UNRESOLVED_DEAL_REFERENCE'})
        intents.append('CHAT')
        return
    ack_ruling = ack_ruling_full[:3] if ack_ruling_full is not None else None
    ack_src = ack_ruling_full[3] if ack_ruling_full is not None else None
    for raw_ln in raw_lines:
        if rep is not None and rep.cur is not None:
            rep.close_line()
        # DIR-P0-3：逐行识别引用对话中的说话人前缀（如 `(1)本方:` / `我方:` / `(2)对方:` / `经纪商:`）及本方机器人标，
        # 保留单行极性而不把多说话人对话全部压平为外层 is_sent。
        if (
            re.match(r'^(?:(?:[（(]\d+\s*(?:本方|我方)?[)）]|[1-9]\.)\s*)?(?:本方|我方)\s*[:：]|^[（(]\d+\s*(?:本方|我方)[)）]', raw_ln)
            or _ends_with_own_bot_marker(raw_ln, identity_profile)
            or _starts_with_own_bot_marker(raw_ln, identity_profile)
        ):
            line_dir = 'sent'
        elif re.match(r'^(?:(?:[（(]\d+\s*(?:对方|经纪商)?[)）]|[1-9]\.)\s*)?(?:对方|经纪商)\s*[:：]|^[（(]\d+\s*(?:对方|经纪商)[)）]', raw_ln):
            line_dir = 'received'
        else:
            line_dir = base_direction
        # 本方转发单券盘口再说“你 bid 2.28”时，主语是对手。只调整该段的报价角色，
        # 不能改消息发送者，更不能将对手价格变成本方实盘。
        attributed = (same_message_anchor and base_direction=='sent' and line_dir=='sent' and
                      re.fullmatch(r'\s*(你们?|您|贵方|贵司)\s*(?:的\s*)?(bid|ofr|offer)\s*[:：]?\s*\d+\.\d+\s*%?\s*[!！。.~]*', raw_ln, re.I))
        if attributed:
            line_dir = 'received'
            raw_ln = raw_ln[attributed.end(1):].lstrip()
            state['sources'][mid]['reported_counter_quote'] = True
        direction = line_dir
        is_sent = (direction == 'sent')
        line_message = message if line_dir == base_direction else {**message, 'message_direction': line_dir}
        if attributed:
            line_message['sender_id'] = message.get('counterparty_sender_id')
        ln = _strip_own_bot_marker(raw_ln, identity_profile)
        # 仅剥离列表序号如 "(1)本方:" / "1. 112603030.IB" / "1.我方..."，绝不能误剥离小数收益率如 "2.02继续bid"、"2.23"
        ln = re.sub(
            r'^(?:[（(]\d+\s*(?:本方|我方|对方|经纪商)?[)）]\s*(?:(?:本方|我方|对方|经纪商)[:：])?|[1-9]\.\d+\s*[:：]\s*|[1-9]\.(?=\s*(?:本方|我方|对方|经纪商|\d{6,9}(?![0-9A-Za-z])))\s*(?:(?:本方|我方|对方|经纪商)[:：])?|(?:本方|我方|对方|经纪商)[:：])\s*',
            '',
            ln,
        ).strip()
        if not ln:
            continue
        synthetic_seg = joined_two_lines
        if shared_dir_header and not re.search(r'(?<![A-Za-z])(bid|ofr|offer)(?![A-Za-z])', ln, re.I):
            ln = f'{ln} {shared_dir_header}'
            synthetic_seg = True
        seg_rec = rep.open_line(ln, synthetic=synthetic_seg) if rep is not None else None
        seg_text_base = ln
        # === 填槽前门闩（在撤单、方向、价量提取之前执行）===
        # (a) 疑问/试探子句不改价、不改量、不改方向：先剔除疑问子句，只用剩余肯定句继续
        availability = _PRICED_AVAILABILITY.fullmatch(seg_text_base) if seg_text_base == s_no_emoji else None
        if availability:
            ln_kept, dropped_questions, q_spans, ln_blanked_q = seg_text_base, [], [], seg_text_base
        else:
            ln_kept, dropped_questions, q_spans, ln_blanked_q = _strip_question_clauses_with_spans(seg_text_base, is_sent)
        line_has_pending_ask = bool(
            is_sent and dropped_questions and any(re.search(r'问问|能不能|好点|谈谈|再看看', dq) for dq in dropped_questions)
        )
        if seg_rec is not None:
            for qa, qb in q_spans:
                seg_rec.add_consumed(qa, qb, 'question', seg_text_base[qa:qb])
        if dropped_questions:
            if not ln_kept or not re.search(r'[0-9A-Za-z\u4e00-\u9fff]', ln_kept):
                gate_reasons.append('QUESTION')
                if rep is not None:
                    rep.gate('QUESTION', speech_act='QUESTION')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                # 疑问句不改价/量/方向，但句中点名的唯一债券要成为后续短句的焦点（如对方问「光大还能要吗」，我方再说「也给我吧」；
                # 若本方首次点名新券询问「281256.SH 26远沐02 有吗」，仅登记无价量券身份锚点供下轮「能出 3k」归属）
                q_joined = '；'.join(dropped_questions)
                q_ancs, _ = _match_explicit_bonds_in_text(state, q_joined)
                if not q_ancs:
                    qb_code, qb_mkt, qb_name, _ = _extract_new_bond_from_line(q_joined)
                    if qb_code or qb_name:
                        _upsert_bond_anchor(
                            state,
                            bond_code=qb_code,
                            bond_name=qb_name,
                            market=qb_mkt,
                            message_id=mid,
                        )
                        q_ancs, _ = _match_explicit_bonds_in_text(state, q_joined)
                if len(q_ancs) == 1:
                    q_anc = q_ancs[0]
                    q_inq = next(
                        (
                            i for i in reversed(_active_inquiries(state))
                            if _matches_anchor(i, q_anc)
                        ),
                        None,
                    )
                    if q_inq:
                        _set_focus(state, q_inq['inquiry_id'])
                    else:
                        state['focus_inquiry_id'] = None
                    if q_anc.get('last_quote_id'):
                        state['focus_quote_id'] = q_anc['last_quote_id']
                    attribution_records.append((
                        'NONE',
                        f"疑问/试探句不改价、不改量、不改方向，仅把焦点切到 {q_anc.get('bond_name') or q_anc.get('bond_code')}",
                    ))
                    continue
                attribution_records.append(('NONE', f"疑问/试探句不改价、不改量、不改方向：{'；'.join(dropped_questions)[:60]}"))
                continue
            ln_work = ln_blanked_q
            ln = ln_kept
        else:
            ln_work = seg_text_base

        if _DOCUMENT_OBJECT_RE.search(ln_work):
            for piece in re.finditer(r'[^，,。；;！!]+', ln_work):
                if _document_request(piece[0]):
                    start, end = piece.span()
                    if seg_rec is not None:
                        seg_rec.add_consumed(start, end, 'hold', seg_text_base[start:end])
                    ln_work = ln_work[:start] + ' ' * (end - start) + ln_work[end:]
            ln = ln_work.strip(' \t，,。；;！!~～')
            if not ln:
                gate_reasons.append('HOLD_CHAT')
                if rep is not None:
                    rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                continue

        # (a2) R7: 条件预授权门闩（如 "不行就点哈"、"79也行 你看着不对就拿了吧"）
        ln_cond_kept, dropped_conds, cond_spans, ln_blanked_qc = _strip_conditional_clauses_with_spans(ln_work)
        line_had_conditional_stripped = bool(dropped_conds)
        if seg_rec is not None:
            for ca, cb in cond_spans:
                seg_rec.add_consumed(ca, cb, 'hold', seg_text_base[ca:cb])
        if dropped_conds:
            _kept_core = _strip_confirm_decor(ln_cond_kept).rstrip('呀啊哈哦喔嘛呢啦吧')
            _kept_is_hold_only = bool(_kept_core and not re.search(r'\d', _kept_core) and ACK_ONLY_RE.match(_kept_core))
            if not ln_cond_kept or not re.search(r'[0-9A-Za-z\u4e00-\u9fff]', ln_cond_kept) or _kept_is_hold_only:
                gate_reasons.append('CONDITIONAL')
                if rep is not None:
                    rep.gate('CONDITIONAL', speech_act='HOLD_CHAT')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                # R8: 无券无价条件句（如 R9 "不行就点哈"）回切到存在 has_pending_ask 的未结案询价，不改任何槽位
                if not re.search(r'\d', ln_work):
                    pending_ask_inqs = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i) and i.get('has_pending_ask')]
                    if len(pending_ask_inqs) == 1:
                        _set_focus(state, pending_ask_inqs[0]['inquiry_id'])
                attribution_records.append(('NONE', f"条件预授权句不触发拍板承接：{'；'.join(dropped_conds)[:60]}"))
                continue
            ln_work = ln_blanked_qc
            ln = ln_cond_kept

        ln_work, refused_spans = _mask_refused_terms(ln_work)
        if refused_spans:
            if seg_rec is not None:
                for ra, rb in refused_spans:
                    seg_rec.add_consumed(ra, rb, 'hold', seg_text_base[ra:rb])
            ln = ln_work.strip(' \t，,。；;！!~～')
            if not ln:
                gate_reasons.append('NEGATION')
                if rep is not None:
                    rep.gate('NEGATION', speech_act='HOLD_CHAT')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                attribution_records.append(('NONE', '拒绝的价量不更新报价或询价'))
                continue

        # 参考价只保留在原消息及本轮核查记录中，不能改盘口，也不能让模型再补回这一价格。
        reference_prices = []
        without_reference = _mask_market_trades(ln_work, reference_prices)
        if without_reference != ln_work:
            gate_reasons.append('MARKET_TRADE_REFERENCE')
            if same_message_quote and len(reference_prices) == 1:
                for quote in quote_results:
                    if quote['quote_id'] == same_message_quote['quote_id']:
                        quote['market_trade_reference'] = {'yield_pct': reference_prices[0], 'message_id': mid}
            ln_work = without_reference
            ln = ln_work.strip(' \t，,。；;！!~～')
            if not re.search(r'\d|点|拿|要|给我|给你|撤|改|取消|tkn|gvn|done', ln, re.I):
                if not intents:
                    intents.append('CHAT')
                if rep is not None:
                    rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                continue

        # 时长不参与报价、改量和纯应答的上文判定，保留原始证据的位置。
        if _DURATION_RE.search(ln):
            ln_work = _DURATION_RE.sub(lambda m: ' ' * len(m[0]), ln_work)
            ln = _DURATION_RE.sub(' ', ln).strip()
            if not ln or (not re.search(r'\d', ln) and re.search(r'等|稍后|一会|问问|看看', ln)):
                gate_reasons.append('HOLD_CHAT')
                if rep is not None:
                    rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                continue
        if _KEEP_TERM.search(ln_work):
            keep = {bool(re.fullmatch(_SIZE_FIELD, m['field'])) for m in _KEEP_TERM.finditer(ln_work)}
            remainder = _KEEP_TERM.sub(lambda m: ' ' * len(m[0]), ln_work)
            if ((True in keep and (re.search(_SIZE_FIELD, remainder)
                                   or amount_expression_spans(remainder, domain='spot') != ([], [])))
                    or (False in keep and re.search(r'价|收益率', remainder))):
                gate_reasons.append('DEAL_VOLUME_CONFLICT')
                issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
                state['sources'][mid]['invalid_terms'] = True
                intents.append('CHAT')
                continue
            ln_work = remainder
            ln = remainder.strip(' ,，;；。')
            if not ln:
                gate_reasons.append('HOLD_CHAT')
                continue
        if re.search('改|更正|换', ln) and _AMEND_REFUSAL.search(ln):
            gate_reasons.append('NEGATION')
            if rep is not None:
                rep.gate('NEGATION', speech_act='HOLD_CHAT')
            continue
        if _consume_strict_deal_amend_utterance(
            state, line_message, ln, amendment_results=amendment_results, deal_results=deal_results,
            current_items=current_items, intents=intents, attribution_records=attribution_records, seg_rec=seg_rec,
            issues=issues, gate_reasons=gate_reasons, original_line=seg_text_base,
        ):
            continue

        # (a3) 应答语语义（统一口径）：整条消息是纯应答语时，含义只由最近上文决定。
        #      成交意向 → 按「好」走既有拍板路径（发言方轮次等既有门闩不变）；确定性修改 → 确认该修改（修改本身已在上文生效）；
        #      其他 → 无业务含义：不改状态价量、不挂询价。K9（在位数字 1/11/111）由此收窄。
        forced_ack_confirm = False
        if ack_ruling is None and _is_partial_element_ack(ln_work):
            # 单要素应答：不算确认成交、不拍板，不改状态价量；模型给的确认提示同样否决
            gate_reasons.append('PARTIAL_ELEMENT_ACK')
            if rep is not None:
                rep.gate('PARTIAL_ELEMENT_ACK', speech_act='HOLD_CHAT')
                p_hint = speech_act_hints.get(seg_rec.segment_id) if (seg_rec is not None and speech_act_hints) else None
                if p_hint is not None:
                    rep.record_hint_result(str(p_hint.get('source_patch_id') or ''), False, 'ignored:PARTIAL_ELEMENT_ACK')
            if 'ACK' not in intents:
                intents.append('ACK')
            attribution_records.append(('NONE', f"单要素应答「{ln_work.strip()[:20]}」不算确认成交，不改状态与价量"))
            continue
        if ack_ruling is not None:
            ack_kind, ack_why, ack_target = ack_ruling
            if ack_kind == 'DEAL_INTENT':
                forced_ack_confirm = True
                ln = '好'
                ln_work = '好'
                attribution_records.append(('L5_TEMPORAL_FOCUS', f"应答语确认：{ack_why}"))
            else:
                ack_gate = {'MODIFY': 'ACK_CONFIRM_MODIFY', 'DEAL_DONE': 'ACK_DEAL_DONE'}.get(ack_kind, 'ACK_NO_CONTEXT')
                gate_reasons.append(ack_gate)
                if rep is not None:
                    rep.gate(ack_gate, speech_act='HOLD_CHAT')
                if 'ACK' not in intents:
                    intents.append('ACK')
                if ack_kind == 'MODIFY' and ack_target and str(ack_target).startswith('si-'):
                    target_inquiry_ids.append(ack_target)
                attribution_records.append(('NONE', f"应答语（{ack_kind}）：{ack_why}；不改状态与价量"))
                continue

        # (a3-1) 顶层意图拦截：纯在位/收到数字 1{1,6}（含问号/标点、与过程语或单券名同句）在进入撤单、方向、价量提取前即拦截
        if not forced_ack_confirm:
            _p1_base = _strip_emoji_tokens(ln_work).strip()
            if re.fullmatch(r'1{1,6}\s*[!！?？。.~～，,]*', _p1_base):
                gate_reasons.append('ACK_DIGITS')
                if rep is not None:
                    rep.gate('ACK_DIGITS', speech_act='HOLD_CHAT')
                if 'ACK' not in intents:
                    intents.append('ACK')
                attribution_records.append(('NONE', f"整句 '{_p1_base}' 表示收到/在位，顶层意图拦截，不关联询价、不改价"))
                continue
            _p1_rem = _p1_base
            _p1_stripped = False
            _p1_lead = re.match(
                r'^(1{1,6})(?=(?:[,，](?!\d)|[、。！!？?~～]+|[\s]+(?!(?:[,+\-.)）:：]|bid|ofr|offer|点|要|拿|收|给|出|买|卖|行权|到期|万|亿|kw?|w|e|%|bp))))\s*(?:(?:[,，](?!\d)|[、。！!？?~～\s])+)',
                _p1_rem,
                re.I,
            )
            if _p1_lead:
                _p1_rem = _p1_rem[_p1_lead.end():].strip()
                _p1_stripped = True
            _p1_trail = re.search(
                r'(?<!bid)(?<!ofr)(?<!offer)(?<![价格收益率净全估值改到为成至给收买卖点拿要+\-])(?:(?<!\d)[，,]+|[、。！!？?~～]+|\s+)(1{1,6})\s*[!！?？。.~～]*$',
                _p1_rem,
                re.I,
            )
            if _p1_trail and not re.search(r'(?:bid|ofr|offer|价格?|收益率|净价|全价|估值|改|到|为|成|至|给|出|收|买|卖|点|拿|要|[+\-])\s*$', _p1_rem[:_p1_trail.start()], re.I):
                _p1_rem = _p1_rem[:_p1_trail.start()].strip(' \t，,、。！!？?~～')
                _p1_stripped = True
            if _p1_stripped:
                if (
                    not _p1_rem
                    or ACK_ONLY_RE.match(_p1_rem)
                    or _is_pure_ack(_p1_rem)
                    or _is_decor_only(_p1_rem)
                    or re.fullmatch(
                        r'(?:(?:我|我们)?(?:去|先|再)?(?:问问?|看看|看下|看一下|查下|核实下|确认下|聊下)|'
                        r'稍等(?:一下|下)?|等(?:一下|下|我(?:问问?|看看|确认下))|马上(?:好|来)?|在的?|来了)'
                        r'[哈啊呀吧哦喔嘛呢啦!！?？。.~～，,\s]*',
                        _p1_rem,
                    )
                ):
                    gate_reasons.append('ACK_DIGITS')
                    if rep is not None:
                        rep.gate('ACK_DIGITS', speech_act='HOLD_CHAT')
                    if 'ACK' not in intents:
                        intents.append('ACK')
                    attribution_records.append(('NONE', f"顶层意图拦截在位数字与过程语「{ln_work.strip()[:24]}」，不进入方向与价量解析"))
                    continue
                _p1_bo_keys = _bond_only_keys(state, _p1_rem)
                if _p1_bo_keys:
                    _p1_bo_deal = any(
                        _bond_identity_keys((d.get('fields') or {}).get('bond_code'), (d.get('fields') or {}).get('bond_name')) & _p1_bo_keys
                        for d in _live_deals(state)
                    )
                    _p1_bo_open = next(
                        (
                            i for i in reversed(_active_inquiries(state))
                            if not i.get('deal_locked')
                            and _bond_identity_keys(i['fields'].get('bond_code'), i['fields'].get('bond_name')) & _p1_bo_keys
                        ),
                        None,
                    )
                    if _p1_bo_deal and _p1_bo_open is None:
                        gate_reasons.append('DEAL_LOCKED')
                        if rep is not None:
                            rep.gate('DEAL_LOCKED', speech_act='HOLD_CHAT')
                        if 'CHAT' not in intents:
                            intents.append('CHAT')
                    else:
                        if _p1_bo_open is not None:
                            _set_focus(state, _p1_bo_open['inquiry_id'])
                        gate_reasons.append('ACK_DIGITS')
                        if rep is not None:
                            rep.gate('ACK_DIGITS', speech_act='HOLD_CHAT')
                        if 'ACK' not in intents:
                            intents.append('ACK')
                    attribution_records.append(('NONE', f"顶层意图拦截在位数字+券名「{ln_work.strip()[:24]}」，不作收益率或数量"))
                    continue
                # 若剩余部分含真实业务内容（如 '11 250205.IB 2.25 bid 5000'），在顶层先剥离在位 1{1,6} 再进入方向/价量
                ln_work = _p1_rem
                ln = _p1_rem

        bare_core = None if forced_ack_confirm else _bare_numeric_core(ln)
        # 成交后整句只有券名/券码（指定标的）：该券已有有效成交、又没有在谈的未锁定询价时，按成交锁定处理，
        # 我方、对手发都一样（DEAL_LOCKED，不改状态、不另开询价）
        if not forced_ack_confirm:
            bo_keys = _bond_only_keys(state, ln_work)
            if bo_keys:
                bo_deal = any(
                    _bond_identity_keys((d.get('fields') or {}).get('bond_code'), (d.get('fields') or {}).get('bond_name')) & bo_keys
                    for d in _live_deals(state)
                )
                bo_open = any(
                    not i.get('deal_locked')
                    and _bond_identity_keys(i['fields'].get('bond_code'), i['fields'].get('bond_name')) & bo_keys
                    for i in _active_inquiries(state)
                )
                if bo_deal and not bo_open:
                    gate_reasons.append('DEAL_LOCKED')
                    if rep is not None:
                        rep.gate('DEAL_LOCKED', speech_act='HOLD_CHAT')
                    if 'CHAT' not in intents:
                        intents.append('CHAT')
                    attribution_records.append(('NONE', f"成交后只点名券「{ln_work.strip()[:20]}」：成交锁定，不改原成交，也不另开询价"))
                    continue
        if bare_core is not None:
            # (b) K9: 整句全为 1（1/11/111/1111/11111…）表示收到/在位，不改价、不换券、不挂载任何询价单
            if re.fullmatch(r'1{1,6}', bare_core):
                gate_reasons.append('ACK_DIGITS')
                if rep is not None:
                    rep.gate('ACK_DIGITS', speech_act='HOLD_CHAT')
                if 'ACK' not in intents:
                    intents.append('ACK')
                attribution_records.append(('NONE', f"整句 '{bare_core}' 表示收到/在位，不关联询价，不改价"))
                continue
            # (c) 整句两位且以 0 开头（如 02）是无法对应价格缩写规则的未知数字碎片
            if re.fullmatch(r'0\d', bare_core):
                gate_reasons.append('UNKNOWN_SHORT_CODE')
                if rep is not None:
                    rep.gate('UNKNOWN_SHORT_CODE')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                attribution_records.append(('NONE', f"整句 '{bare_core}' 为未知数字碎片，不作收益率"))
                continue
            # (d) 多券并存且无引用时，孤立尾数不猜落在哪一只
            if re.fullmatch(r'\d{2,4}', bare_core) and not (reference and reference.get('has_reference')) and same_message_anchor is None:
                act_now = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
                cand_keys = (
                    {_norm_bond_name_key(i['fields'].get('bond_name')) or str(i['fields'].get('bond_code') or '') for i in act_now}
                    if act_now
                    else set((state.get('bond_anchors') or {}).keys())
                )
                if len(cand_keys) > 1:
                    gate_reasons.append('AMBIGUOUS_ORPHAN_SHORTHAND')
                    if rep is not None:
                        rep.gate('AMBIGUOUS_ORPHAN_SHORTHAND')
                    issues.append({'message_id': mid, 'code': 'AMBIGUOUS_SHORTHAND_TARGET'})
                    if 'CHAT' not in intents:
                        intents.append('CHAT')
                    attribution_records.append((
                        'UNRESOLVED',
                        f"多只债券并存且无引用，孤立尾数 '{bare_core}' 不猜测归属（AMBIGUOUS_SHORTHAND_TARGET）",
                    ))
                    continue

        # 撤单检测（R8 第4条 + R9）：小写 ref/REF!、显式 "bid 2.33% 0"（数量为 0）或显式中文撤单/撤掉/撤销/作废指令
        has_ref_cancel = bool(re.search(r'(?<![A-Za-z])ref(?![A-Za-z])|REF!', ln, re.I))
        zero_vol_cancel = bool(re.search(
            r'(?<![A-Za-z])(?:(?:bid|ofr)\s+\d+(?:\.\d+)?%?|\d+(?:\.\d+)?%?\s+(?:bid|ofr))\s+0\s*$', ln, re.I,
        ))
        # 明确要求撤销报价时只处理报价本身。引用不唯一、已结案或引用失效时不得改动旁边的询价或成交。
        quote_only_cancel = re.fullmatch(
            r'(?:(?:撤销|撤掉|取消|作废)\s*(?:这笔|该笔|本笔)?报价|(?:这笔|该笔|本笔)?报价\s*(?:撤销|撤掉|取消|作废))'
            r'(?:吧|了|哦|呀)?\s*[!！。.~～]*', ln,
        )
        has_cn_cancel = bool(
            quote_only_cancel or
            re.search(
                r'(?<!不)(?<!别)(?<!未)(?<!没)(?:撤单|撤掉|撤销|撤了|报价作废|询价作废|(?:这笔|这个|本笔|刚才那笔)?(?:取消|作废|不出了|不收了|不要了))(?:吧|了|哦|呀)?\s*[!！。.~～]*$',
                ln,
            )
            or re.fullmatch(
                r'(?:这笔|这个|本笔|报价|询价)?\s*(?:撤单|撤掉|撤销|撤了|作废|取消|算了)(?:吧|了|哦|呀)?\s*[!！。.~～]*',
                ln,
            )
        )
        if has_ref_cancel or zero_vol_cancel or has_cn_cancel:
            if re.search(r'(?:不要|无需|不必|不用|别|不|未|没)\s*(?:撤|取消|作废|ref)', ln, re.I):
                gate_reasons.append('NEGATION')
                if rep is not None:
                    rep.gate('NEGATION', speech_act='HOLD_CHAT')
                continue
            explicit_ancs_pre, c_anc_spans_pre = _match_explicit_bonds_in_text(state, ln)
            bcode_pre, bmkt_pre, bname_pre, c_new_spans_pre = _extract_new_bond_from_line(ln)
            if (bcode_pre or bname_pre) and explicit_ancs_pre:
                if not any(
                    (bcode_pre and a.get('bond_code') == bcode_pre) or (bname_pre and a.get('bond_name') == bname_pre)
                    for a in explicit_ancs_pre
                ):
                    explicit_ancs_pre = []
            c_masked_pre = list(ln)
            for a_i, b_i in [*c_anc_spans_pre, *c_new_spans_pre]:
                for k_i in range(max(0, a_i), min(len(c_masked_pre), b_i)):
                    c_masked_pre[k_i] = ' '
            c_work_pre = re.sub(r'(?<![0-9])0\s*$', ' ', ''.join(c_masked_pre)) if zero_vol_cancel else ''.join(c_masked_pre)
            c_dec_yields_pre = [
                float(m_y.group(1))
                for m_y in re.finditer(r'(?<![0-9.])(\d+\.\d+)%?', c_work_pre)
                if 0.3 <= float(m_y.group(1)) <= 15.0
            ]
            c_digit_toks_pre = (
                [m_d.group(1) for m_d in re.finditer(r'(?<![0-9.])(\d{2,4})(?![0-9.%号])', c_work_pre)]
                if not c_dec_yields_pre
                else []
            )
            # 业务口径：裸撤单（无显式券/价/指示词、非 ref、非 0 量、非撤销报价/不出了/不要了/取消）必须要么有消息引用、要么处于成交阶段；
            # 询报价阶段无引用说撤单，不处理（不撤任何询价或报价）。
            is_bare_cancel = bool(
                re.fullmatch(r'撤单(?:吧|了|哦|呀)?\s*[!！。.~～]*', ln)
                and not has_ref_cancel
                and not zero_vol_cancel
                and not quote_only_cancel
                and not explicit_ancs_pre
                and not bcode_pre
                and not bname_pre
                and not c_dec_yields_pre
                and not c_digit_toks_pre
            )
            if is_bare_cancel and not referenced and not message.get('target_quote_id'):
                focus_stage_c = (state.get('conversation_focus') or {}).get('stage')
                act_inqs_c = _active_inquiries(state)
                act_quotes_c = [q for q in state.get('quotes', []) if q.get('status') == 'active']
                live_deals_c = [d for d in _live_deals(state) if _deal_on_message_day(state, d, message)]
                in_deal_stage_c = bool(focus_stage_c == 'deal' or (not act_inqs_c and not act_quotes_c and live_deals_c))
                if not in_deal_stage_c:
                    gate_reasons.append('NO_TARGET')
                    if rep is not None:
                        rep.gate('NO_TARGET', speech_act='HOLD_CHAT')
                    if 'CHAT' not in intents:
                        intents.append('CHAT')
                    attribution_records.append(('NONE', '询报价阶段无引用说撤单，不处理且不撤销任何询价或报价'))
                    continue
                # 仅当无在途 matched 询价（独立成交单/已结案 formal 成交）时直接按成交撤回；
                # 存在口头 matched 询价时继续走下方统一撤单路径，确保同步撤销关联成交并将父询价置为 cancelled。
                if not act_inqs_c:
                    fids_c = (
                        ((state.get('conversation_focus') or {}).get('group_ids')
                         or (state.get('conversation_focus') or {}).get('ids') or [])
                        if focus_stage_c == 'deal'
                        else []
                    )
                    deal_cands_c = [d for d in live_deals_c if d['deal_id'] in fids_c] if fids_c else live_deals_c
                    gate_reasons.append('CANCEL')
                    if rep is not None:
                        rep.gate('CANCEL', speech_act='CANCEL_INTENT')
                    if len(deal_cands_c) == 1:
                        _withdraw_deal(state, deal_cands_c[0], mid, target_inquiry_ids)
                        if deal_results is not None:
                            deal_results.append(copy.deepcopy(deal_cands_c[0]))
                        attribution_records.append(('L5_TEMPORAL_FOCUS', f"成交阶段撤单，撤销当前成交 {deal_cands_c[0]['deal_id']}"))
                    else:
                        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
                        attribution_records.append(('UNRESOLVED', '成交阶段存在多笔成交且无唯一撤单目标'))
                    if 'CANCEL' not in intents:
                        intents.append('CANCEL')
                    continue
            gate_reasons.append('CANCEL')
            if rep is not None:
                rep.gate('CANCEL', speech_act='CANCEL_INTENT')
                m_cref = re.search(r'(?<![A-Za-z])ref!?|撤单|撤掉|撤销|撤了|报价作废|询价作废|取消|作废|算了', seg_text_base, re.I)
                if m_cref:
                    seg_rec.add_consumed(*m_cref.span(), 'confirm', m_cref.group(0))
            if quote_only_cancel:
                closed = _closed_quote_ids(state)
                candidates = [
                    q for q in state['quotes']
                    if q.get('status') == 'active' and q.get('quote_id') not in closed
                    and (not referenced or _lot_is_referenced(q, refs))
                ]
                if len(candidates) == 1:
                    _cancel_active_quote(state, candidates[0], mid, quote_results, target_quote_ids)
                    attribution_records.append(('L2_REPLY_REFERENCE' if referenced else 'L3_UNIQUE_ACTIVE',
                                                '撤销已唯一定位的活跃报价'))
                else:
                    issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
                    attribution_records.append(('UNRESOLVED', '未能唯一定位可撤销的报价'))
                if 'CANCEL' not in intents:
                    intents.append('CANCEL')
                continue
            if any(eid.startswith(('bd-', 'sd-')) for eid in refs):
                target = _reply_targets_deal(state, message)
                if target is None:
                    issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
                else:
                    _withdraw_deal(state, target, mid, target_inquiry_ids)
                    if deal_results is not None:
                        deal_results.append(copy.deepcopy(target))
                intents.append('CANCEL')
                continue
            explicit_ancs, c_anc_spans = explicit_ancs_pre, c_anc_spans_pre
            bcode, bmkt, bname, c_new_spans = bcode_pre, bmkt_pre, bname_pre, c_new_spans_pre
            c_dec_yields = c_dec_yields_pre
            c_digit_toks = c_digit_toks_pre
            target_inq, target_anc, lvl, rsn = _resolve_target_context(
                state, message, ln, explicit_ancs, c_dec_yields, c_digit_toks, reference=reference
            )
            act_inqs = _active_inquiries(state)
            act_quotes = [q for q in state.get('quotes', []) if q.get('status') == 'active']
            act_quote_bkeys = {
                _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
                for q in act_quotes
            }

            cancel_target_inq = None
            if target_anc and lvl == 'L1_EXPLICIT_BOND' and not (bcode and target_anc.get('bond_code') and bcode != target_anc.get('bond_code')):
                bkey = target_anc['bond_key']
            elif bcode or bname:
                bkey = _find_anchor_key(state, bcode, bname) or _bond_key(bcode, bname)
            elif target_anc and lvl in ('L2_REPLY_REFERENCE', 'L3_UNIQUE_ACTIVE', 'L4_PRICE_ANCHOR'):
                bkey = target_anc['bond_key']
            elif not act_inqs and len(act_quote_bkeys) == 1:
                bkey = next(iter(act_quote_bkeys))
                lvl = 'L3_UNIQUE_ACTIVE'
                rsn = f'会话唯一活跃报价债券 {bkey}'
            elif len(act_inqs) == 1:
                cancel_target_inq = act_inqs[0]
                bkey = _bond_key(act_inqs[0]['fields'].get('bond_code'), act_inqs[0]['fields'].get('bond_name'))
                lvl = 'L3_UNIQUE_ACTIVE'
                rsn = f"会话唯一活跃询价 {act_inqs[0]['inquiry_id']}"
            else:
                # 若存在已拍板待成交（matched）询价或本方已报出价量的活跃询价（如 R223 "满了 ref" 撤销刚拍板的 24徽商银行永续债01，而非本方尚未报价的寻券单），优先撤销最近一笔本方有价量的待成交/活跃询价
                matched_inqs = [i for i in act_inqs if i.get('status') == 'matched']
                our_priced_inqs = [
                    i for i in act_inqs
                    if i['fields'].get('yield_pct') is not None or i['fields'].get('volume_wan') is not None
                ]
                target_has_our_order = bool(
                    target_inq is not None
                    and (
                        not is_sent
                        or target_inq['fields'].get('yield_pct') is not None
                        or target_inq['fields'].get('volume_wan') is not None
                    )
                )
                if len(matched_inqs) == 1:
                    cancel_target_inq = matched_inqs[0]
                    bkey = _bond_key(cancel_target_inq['fields'].get('bond_code'), cancel_target_inq['fields'].get('bond_name'))
                    lvl = 'L5_TEMPORAL_FOCUS'
                    rsn = f"撤销当前待成交询价 {cancel_target_inq['inquiry_id']}"
                elif is_sent and not target_has_our_order and (matched_inqs or our_priced_inqs):
                    cancel_target_inq = (matched_inqs or our_priced_inqs)[-1]
                    bkey = _bond_key(cancel_target_inq['fields'].get('bond_code'), cancel_target_inq['fields'].get('bond_name'))
                    lvl = 'L5_TEMPORAL_FOCUS'
                    rsn = f"撤销本方最近有效报价/待成交询价 {cancel_target_inq['inquiry_id']}"
                elif target_inq is not None and act_inqs:
                    cancel_target_inq = target_inq
                    bkey = _bond_key(target_inq['fields'].get('bond_code'), target_inq['fields'].get('bond_name'))
                else:
                    bkey = None

            if bkey is None and (len(act_inqs) > 1 or len(act_quotes) > 1):
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
                if 'CANCEL' not in intents:
                    intents.append('CANCEL')
                attribution_records.append((
                    'UNRESOLVED',
                    '会话存在多条活跃报价或询价且无唯一撤单目标（AMBIGUOUS_CANCEL_TARGET）',
                ))
                continue

            c_code_ref = bcode or (cancel_target_inq['fields'].get('bond_code') if cancel_target_inq else None) or (target_anc.get('bond_code') if target_anc else None)
            c_name_ref = bname or (cancel_target_inq['fields'].get('bond_name') if cancel_target_inq else None) or (target_anc.get('bond_name') if target_anc else None)

            # 同券不同档不能共用撤单。只缩小作用范围，不改原有单券撤单与成交撤回逻辑。
            same_inqs = [i for i in state['inquiries'] if _inquiry_matches_bond(i, c_code_ref, c_name_ref)]
            same_qs = [q for q in act_quotes if _inquiry_matches_bond(q, c_code_ref, c_name_ref)]
            if len(same_inqs) > 1 or len(same_qs) > 1 or (refs and (same_inqs or same_qs)):
                open_inqs = [i for i in same_inqs if not _is_focus_closed(state, i)]
                side, quote_side = _detect_direction(ln, direction, identity_profile=identity_profile)
                price = c_dec_yields[0] if len(c_dec_yields) == 1 else None
                chosen = _inquiry_lot(open_inqs, refs, side, (price, None, None), None, counter=not is_sent)
                if chosen:
                    act_inqs = [chosen]
                    act_quotes = [q for q in same_qs if q['quote_id'] in (chosen.get('related_quote_ids') or [])]
                else:
                    act_inqs = []
                    act_quotes = [
                        q for q in same_qs if q['quote_id'] not in _closed_quote_ids(state)
                        and (_lot_is_referenced(q, refs) if refs else (
                            price is not None and _num_close(q['fields'].get('yield_pct'), price)
                            and (not quote_side or q['fields'].get('quote_side') == quote_side)
                        ))
                    ]
                if not act_inqs and len(act_quotes) != 1:
                    issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
                    if 'CANCEL' not in intents:
                        intents.append('CANCEL')
                    attribution_records.append(('UNRESOLVED', '同券多档撤单未唯一定位，保留全部原单'))
                    continue
                if len(act_quotes) > 1:
                    act_quotes = [q for q in act_quotes if _lot_is_referenced(q, refs)]

            cancelled_any = False
            if bkey is not None or len(act_inqs) == 1 or len(act_quotes) == 1:
                selected = [
                    inq for inq in act_inqs
                    if (cancel_target_inq is not None and inq['inquiry_id'] == cancel_target_inq['inquiry_id'])
                    or bkey is None
                    or _bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name')) == bkey
                    or _inquiry_matches_bond(inq, c_code_ref, c_name_ref)
                ]
                if not _withdraw_matched_before_cancel(state, selected, mid, deal_results):
                    issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
                    gate_reasons.append('DEAL_VOLUME_CONFLICT')
                    intents.append('CHAT')
                    continue
                for inq in selected:
                    inq['status'] = 'cancelled'
                    inq['version'] += 1
                    inq['updated_message_id'] = mid
                    if state.get('focus_inquiry_id') == inq['inquiry_id']:
                        _set_focus(state, None)
                    target_inquiry_ids.append(inq['inquiry_id'])
                    _link_message_entity(state, mid, inq['inquiry_id'])
                    cancelled_any = True
                for q in act_quotes:
                    if (
                        bkey is None
                        or _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name')) == bkey
                        or _inquiry_matches_bond(q, c_code_ref, c_name_ref)
                    ):
                        _cancel_active_quote(state, q, mid, quote_results, target_quote_ids)
                        cancelled_any = True
            if not cancelled_any and (bcode or bname):
                # 独立撤单语料（如 A006 之前无前序状态）：生成一条完整标准字段的 status='cancelled' 报价记录体现撤单结果
                qid = _alloc_id(state, 'quote', 'sq')
                ym = re.search(r'(\d+\.\d+)%?', ln)
                y_val = float(ym.group(1)) if ym else None
                c_side = 'bid' if re.search(r'(?<![A-Za-z])bid(?![A-Za-z])', ln, re.I) else 'ofr'
                c_fields = _default_quote_fields(
                    bond_code=bcode,
                    market=bmkt or infer_market(bcode or ''),
                    bond_name=bname,
                    quote_side=c_side,
                    bid_yield_pct=y_val if c_side == 'bid' else None,
                    ofr_yield_pct=y_val if c_side != 'bid' else None,
                    bid_volume_wan=0.0 if c_side == 'bid' else None,
                    ofr_volume_wan=0.0 if c_side != 'bid' else None,
                    yield_pct=y_val,
                    volume_wan=0.0,
                    price_notation='ABSOLUTE',
                    raw_price_token=ym.group(1) if ym else None,
                    anchor_yield_pct=y_val,
                )
                enrich_delivery_date_fields(c_fields, message.get('message_time'))
                q_cancel = {
                    'quote_id': qid,
                    'version': 1,
                    'status': 'cancelled',
                    'source_message_id': mid,
                    'updated_message_id': mid,
                    'source_message_ids': [mid],
                    'sender_id': message.get('sender_id'),
                    'message_direction': direction,
                    'fields': c_fields,
                    'evidence_text': str(raw_ln)[:200],
                }
                state['quotes'].append(q_cancel)
                quote_results.append(copy.deepcopy(q_cancel))
                target_quote_ids.append(qid)
                _link_message_entity(state, mid, qid)
            if 'CANCEL' not in intents:
                intents.append('CANCEL')
            attribution_records.append((lvl if (target_anc or bkey) else 'L1_EXPLICIT_BOND', rsn if (target_anc or bkey) else '显式撤单指令'))
            continue

        # 紧邻上一条（或上一批多笔/同券多档）无方向行情的纯方向补充行（如 H141 -> H142 "bid"，或 case38/case39 多笔行情后紧跟单独一行 "ofr"）
        pure_side_m = re.fullmatch(r'(bid|ofr|offer)\s*[*~～!！]*', ln, re.I)
        if pure_side_m and state.get('focus_quote_id'):
            side_norm = 'bid' if pure_side_m.group(1).lower() == 'bid' else 'ofr'
            prev_turn_quotes = [
                q for q in state['quotes']
                if _quote_turn(q) == state.get('turn_seq', 0) - 1
                and q.get('message_direction') == direction
                and q.get('status') == 'active'
                and (not referenced or _lot_is_referenced(q, refs))
            ]
            if prev_turn_quotes:
                sup_qids: list[str] = []
                for fq in prev_turn_quotes:
                    qf = fq['fields']
                    y_val = qf.get('yield_pct') or qf.get('ofr_yield_pct') or qf.get('bid_yield_pct')
                    v_val = qf.get('volume_wan') or qf.get('ofr_volume_wan') or qf.get('bid_volume_wan')
                    qf['quote_side'] = side_norm
                    qf['supplemented_side_on_message_id'] = mid
                    if side_norm == 'bid':
                        qf['bid_yield_pct'], qf['bid_volume_wan'] = y_val, v_val
                        qf['ofr_yield_pct'], qf['ofr_volume_wan'] = None, None
                    else:
                        qf['ofr_yield_pct'], qf['ofr_volume_wan'] = y_val, v_val
                        qf['bid_yield_pct'], qf['bid_volume_wan'] = None, None
                    fq['version'] += 1
                    fq['updated_message_id'] = mid
                    fq['updated_turn_seq'] = state['turn_seq']
                    fq['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time'))
                    anc_k = _field_anchor_key(state, qf)
                    if anc_k and anc_k in state['bond_anchors']:
                        anc_obj = state['bond_anchors'][anc_k]
                        anc_obj['quote_side'] = side_norm
                        anc_obj['bid_yield_pct'] = qf['bid_yield_pct']
                        anc_obj['bid_volume_wan'] = qf['bid_volume_wan']
                        anc_obj['ofr_yield_pct'] = qf['ofr_yield_pct']
                        anc_obj['ofr_volume_wan'] = qf['ofr_volume_wan']
                    quote_results.append(copy.deepcopy(fq))
                    target_quote_ids.append(fq['quote_id'])
                    sup_qids.append(fq['quote_id'])
                    _link_message_entity(state, mid, fq['quote_id'])
                if len(sup_qids) >= 2:
                    state['recent_batch_quote_ids'] = list(sup_qids)
                state['recent_directed_quote_ids'] = list(sup_qids)
                state['recent_directed_quote_turn'] = state.get('turn_seq', 0)
                if seg_rec is not None:
                    seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                    seg_rec.target_refs.extend(sup_qids)
                    seg_rec.written_fields.append('quote_side')
                    seg_rec.add_consumed(0, len(seg_text_base), 'direction', side_norm)
                if 'MODIFY' not in intents:
                    intents.append('MODIFY')
                attribution_records.append(('L5_TEMPORAL_FOCUS', f"补充前序报价 ({len(sup_qids)}笔) 方向为 {side_norm}"))
                continue

        # === R7: B1~B5 拍板确认引擎、STAND_FIRM（「不动了」回退）、否定门闩、过场语与 F-B 言语行为提示注入 ===
        act_kind, act_sub, act_vol = _classify_speech_act(ln, is_sent)
        if constrained and take_action:
            act_kind, act_sub, act_vol = 'PURE_CONFIRM', 'B1', take_size
        elif constrained and act_sub == 'B5' and act_vol is None:
            act_vol = accepted_limit
        singular = is_sent and re.match(
            r'^(?:我们?\s*)?(?:这|那)(?:个|只|支|笔|张)[，,\s]*(?:我们?\s*)?(?:就\s*)?', ln
        )
        if singular and act_kind is None:
            action = _classify_speech_act(ln[singular.end():], True)
            if action[1] in ('B1', 'B2'):
                act_kind, act_sub, act_vol = action
        if (singular and not message.get('target_quote_id')
                and (act_sub in ('B1', 'B2') or re.search(r'给我|给你|点|拿|要|收', ln))
                and not _match_explicit_bonds_in_text(state, ln)[0]):
            # 即使带量，单数指代也不能默认为整组或最后一档。
            anchor = next((q for q in reversed(state['quotes']) if q['quote_id'] == state.get('focus_quote_id')), None)
            batch = [
                q for q in state['quotes'] if q.get('status') == 'active'
                and (_lot_is_referenced(q, refs) if referenced else
                     anchor and q.get('source_message_id') == anchor.get('source_message_id'))
            ]
            if len(batch) > 1 and (referenced or not any(
                not _is_focus_closed(state, i) and i.get('updated_turn_seq', 0) > state.get('focus_quote_turn', 0)
                for i in _active_inquiries(state)
            )):
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_BATCH_TARGET'})
                gate_reasons.append('NO_TARGET')
                if rep is not None:
                    rep.mark_ambiguous([q['quote_id'] for q in batch])
                intents.append('ACK')
                continue
        if forced_ack_confirm and act_kind != 'PURE_CONFIRM':
            act_kind, act_sub, act_vol = 'PURE_CONFIRM', 'B4', None
        # 铁律：任何贴格式化行情报价的消息绝不可能是成交（禁止 B5 口头 done 在带格式化行情消息上触发成交）
        if has_formatted_quote and act_kind == 'PURE_CONFIRM' and act_sub == 'B5':
            act_kind, act_sub, act_vol = None, None, None
        # 条件句门闩：本行含条件词或已剥离条件从句时，禁止进入 B1-B5 拍板/口头成交。
        if act_kind == 'PURE_CONFIRM' and (line_had_conditional_stripped or CONDITIONAL_RE.search(seg_text_base)):
            gate_reasons.append('CONDITIONAL')
            if rep is not None:
                rep.gate('CONDITIONAL', speech_act='HOLD_CHAT')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            attribution_records.append(('NONE', '条件句不触发拍板或口头成交'))
            continue
        active_hint = speech_act_hints.get(seg_rec.segment_id) if (
            seg_rec is not None and speech_act_hints and not refused_spans and not line_had_conditional_stripped
        ) else None
        if active_hint is not None and act_kind is not None:
            if rep is not None:
                rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:NOT_UNKNOWN_ACT')
            active_hint = None
        if act_kind is None and active_hint is not None:
            h_label = str(active_hint.get('label') or '')
            if active_hint.get('negated') or active_hint.get('conditional') or active_hint.get('question'):
                if rep is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:NEGATION_GUARD')
                active_hint = None
            elif h_label in ('PURE_CONFIRM', 'PARTIAL_CONFIRM') and re.search(r'\d', ln) and re.search(
                r'(?<![A-Za-z])(?:done|tkn|taken|gvn|given)(?![A-Za-z])|(?<![市场最新昨日今日二级中介外围同业未没不])成交', ln, re.I
            ):
                # 带价量且自带成交词（done/tkn/gvn/成交）的行由规则的「量价 + 成交尾」路径确定性处理（含生成成交单），
                # 模型确认提示不得把它改走 B4 光确认路径（会丢掉本行价量与成交单）
                if rep is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:RULE_DEAL_PATH')
                active_hint = None
            elif h_label in ('PURE_CONFIRM', 'PARTIAL_CONFIRM'):
                act_kind, act_sub, act_vol = 'PURE_CONFIRM', 'B4', None
            elif h_label == 'STAND_FIRM':
                act_kind, act_sub, act_vol = 'STAND_FIRM', None, None
            elif h_label == 'QUESTION':
                act_kind, act_sub, act_vol = 'QUESTION_HINT', None, None
            elif h_label == 'HOLD_CHAT':
                act_kind, act_sub, act_vol = 'HOLD_CHAT', None, None

        if act_kind == 'QUESTION_HINT':
            gate_reasons.append('QUESTION')
            if rep is not None:
                rep.gate('QUESTION', speech_act='QUESTION')
                if active_hint is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            continue

        if act_kind == 'NEGATION':
            gate_reasons.append('NEGATION')
            if rep is not None:
                rep.gate('NEGATION', speech_act='HOLD_CHAT')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            # 我方否定自己先前的成交意向（如「拿」之后「这个不在库 拿不了」）：尚未成交的待成交询价退回议价中，价量不动
            if is_sent and re.search(r'(?:拿|要|点|收|给|做)不了|不(?:要|拿|点|收)(?!不)|算了', ln):
                neg_inq = _inquiry_by_id(state, state.get('focus_inquiry_id'))
                if (
                    neg_inq is not None
                    and neg_inq.get('status') == 'matched'
                    and not neg_inq.get('deal_locked')
                    and not _inquiry_has_deal(state, neg_inq)
                ):
                    nf = neg_inq['fields']
                    has_cnt = nf.get('counter_yield_pct') is not None or nf.get('counter_volume_wan') is not None
                    neg_inq['status'] = 'negotiating' if has_cnt else 'inquiring'
                    neg_inq['version'] += 1
                    neg_inq['updated_message_id'] = mid
                    target_inquiry_ids.append(neg_inq['inquiry_id'])
                    _link_message_entity(state, mid, neg_inq['inquiry_id'])
                    attribution_records.append(('L5_TEMPORAL_FOCUS', f"我方否定先前的成交意向，询价 {neg_inq['inquiry_id']} 退回议价中（价量不动）"))
            attribution_records.append(('NONE', f"否定句门闩不改价量：{ln[:60]}"))
            continue

        if act_kind == 'STAND_FIRM':
            sf_ancs, sf_spans = _match_explicit_bonds_in_text(state, ln)
            sf_cands: list[str] = []
            sf_inq, _sf_anc, sf_lvl, sf_rsn = _resolve_target_context(
                state, message, ln, sf_ancs, [], [], reference=reference, cand_out=sf_cands
            )
            if seg_rec is not None:
                seg_rec.speech_act = 'STAND_FIRM'
                seg_rec.candidate_refs = list(sf_cands)
                for sa, sb in sf_spans:
                    pos_s = seg_text_base.find(ln[sa:sb])
                    if pos_s >= 0:
                        seg_rec.add_consumed(pos_s, pos_s + (sb - sa), 'bond_name', ln[sa:sb])
                m_hf = HOLD_FIRM_RE.search(seg_text_base)
                if m_hf:
                    seg_rec.add_consumed(*m_hf.span(), 'hold', m_hf.group(0))
            if (
                not is_sent
                and sf_inq is not None
                and sf_inq.get('firm_counter_yield_pct') is not None
                and sf_inq['fields'].get('counter_yield_pct') != sf_inq.get('firm_counter_yield_pct')
            ):
                before_sf = copy.deepcopy(sf_inq['fields'])
                sf_inq['fields']['counter_yield_pct'] = sf_inq['firm_counter_yield_pct']
                sf_inq['last_proposer'] = 'counter'
                _enrich_inquiry_bid_ofr_highlight(sf_inq)
                sf_inq['version'] += 1
                sf_inq['updated_message_id'] = mid
                sf_inq['updated_turn_seq'] = state.get('turn_seq', 0)
                if mid not in sf_inq['source_message_ids']:
                    sf_inq['source_message_ids'].append(mid)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=sf_inq,
                    before_fields=before_sf,
                    after_fields=sf_inq['fields'],
                    attribution_level=sf_lvl,
                    raw_tokens={'counter_yield_pct': (ln, 'STAND_FIRM_ROLLBACK')},
                    message_id=mid,
                )
                current_items.append(copy.deepcopy(sf_inq))
                _set_focus(state, sf_inq['inquiry_id'])
                target_inquiry_ids.append(sf_inq['inquiry_id'])
                _link_message_entity(state, mid, sf_inq['inquiry_id'])
                attribution_records.append((sf_lvl, f"对手坚持原盘口，回退对手收益率至 {sf_inq['firm_counter_yield_pct']}%"))
                if seg_rec is not None:
                    seg_rec.target_refs.append(sf_inq['inquiry_id'])
                    seg_rec.written_fields.append('counter_yield_pct')
                    seg_rec.last_proposer = 'counter'
                if active_hint is not None and rep is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
                if 'COUNTER_QUOTE' not in intents:
                    intents.append('COUNTER_QUOTE')
            else:
                gate_reasons.append('STAND_FIRM_NO_NUMBER')
                if rep is not None:
                    rep.gate('STAND_FIRM_NO_NUMBER', speech_act='STAND_FIRM')
                    if active_hint is not None:
                        rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:NO_ROLLBACK_TARGET')
                if sf_inq is not None:
                    _set_focus(state, sf_inq['inquiry_id'])
                    target_inquiry_ids.append(sf_inq['inquiry_id'])
                    attribution_records.append((sf_lvl, sf_rsn))
                if 'CHAT' not in intents:
                    intents.append('CHAT')
            continue

        if act_kind == 'HOLD_CHAT':
            if rep is not None:
                rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                seg_rec.add_consumed(0, len(seg_text_base), 'hold', seg_text_base)
                if active_hint is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
            if 'ACK' not in intents:
                intents.append('ACK')
            live_fid = _pop_to_live(state)
            if live_fid:
                if not is_sent and re.fullmatch(r'(?:问|去问|我问问|我继续问)', _strip_confirm_decor(ln)):
                    finq_ask = next((i for i in state.get('inquiries', []) if i['inquiry_id'] == live_fid), None)
                    if finq_ask is not None:
                        finq_ask['has_pending_ask'] = True
                target_inquiry_ids.append(live_fid)
                attribution_records.append(('L5_TEMPORAL_FOCUS', f"确认回复关联焦点询价 {live_fid}"))
            continue

        if act_kind == 'PURE_CONFIRM':
            cf_ancs, _ = _match_explicit_bonds_in_text(state, ln)
            # 批量跟进拍板 1：上一轮对方刚通过 "ofr"/"bid" 批量激活多笔行情（如 case39 5笔），本轮我方无特指单券直接说 "要"/"给我吧"/"点吧"
            dir_batch_qids = list(state.get('recent_directed_quote_ids') or [])
            if (
                is_sent
                and act_sub in ('B1', 'B2')
                and not singular
                and not cf_ancs
                and not referenced
                and len(dir_batch_qids) >= 2
                and int(state.get('recent_directed_quote_turn') or 0) == state.get('turn_seq', 0) - 1
            ):
                pref_d = 'ofr' if act_sub == 'B2' else 'bid'
                directed = [q for q in state['quotes'] if q['quote_id'] in dir_batch_qids and q['status'] == 'active']
                if not _take_quote_group(state, directed, message, pref_d, current_items, target_inquiry_ids, target_quote_ids, issues):
                    gate_reasons.append('NO_TARGET')
                    intents.append('ACK')
                    continue
                if seg_rec is not None:
                    seg_rec.speech_act = 'PURE_CONFIRM'
                    seg_rec.target_refs.extend(target_inquiry_ids)
                    seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                if 'MATCH_CONFIRM' not in intents:
                    intents.append('MATCH_CONFIRM')
                attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量拍板承接前序 {len(target_inquiry_ids)} 笔报价"))
                continue

            # 批量跟进拍板 2：当前存在同一批拍板的多笔活跃询价（如 case39 5笔 / case24 3笔），紧接无特指单券的 "好" (B4) 或 "done" (B5)
            # 若纯应答语已通过指定标的回溯到唯一询价（ack_ruling[2]），不再误按整批拍板。
            if not constrained and not cf_ancs and act_sub in ('B4', 'B5') and not message.get('target_quote_id') and not (ack_ruling is not None and ack_ruling[2]):
                batch_inqs = _pending_batch(state, refs, referenced)
                if len(batch_inqs) >= 2:
                    if act_vol is not None:
                        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_BATCH_VOLUME'})
                        gate_reasons.append('NO_TARGET')
                        intents.append('ACK')
                        continue
                    speaker_tag_b = 'our' if is_sent else 'counter'
                    if act_sub == 'B4':
                        if (message.get('conversation_type') != 'group'
                                and all(bi.get('last_proposer') not in (None, speaker_tag_b)
                                        and bi['fields'].get('our_direction_source') != 'default_bid'
                                        for bi in batch_inqs)):
                            for bi in batch_inqs:
                                bf = bi['fields']
                                if is_sent:
                                    if bf.get('counter_yield_pct') is not None:
                                        bf['yield_pct'] = bf['counter_yield_pct']
                                    if bf.get('counter_volume_wan') is not None and bf.get('volume_wan') is None:
                                        bf['volume_wan'] = bf['counter_volume_wan']
                                else:
                                    if bf.get('yield_pct') is not None:
                                        bf['counter_yield_pct'] = bf['yield_pct']
                                    if bf.get('volume_wan') is not None and bf.get('counter_volume_wan') is None:
                                        bf['counter_volume_wan'] = bf['volume_wan']
                                bi['status'] = 'matched'
                                bi['last_proposer'] = speaker_tag_b
                                bi['version'] += 1
                                bi['updated_message_id'] = mid
                                bi['updated_turn_seq'] = state.get('turn_seq', 0)
                                if mid not in bi['source_message_ids']:
                                    bi['source_message_ids'].append(mid)
                                _enrich_inquiry_bid_ofr_highlight(bi)
                                current_items.append(copy.deepcopy(bi))
                                target_inquiry_ids.append(bi['inquiry_id'])
                                _link_message_entity(state, mid, bi['inquiry_id'])
                            if seg_rec is not None:
                                seg_rec.speech_act = 'PURE_CONFIRM'
                                seg_rec.target_refs.extend(target_inquiry_ids)
                                seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                            if 'MATCH_CONFIRM' not in intents:
                                intents.append('MATCH_CONFIRM')
                            attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量确认 {len(batch_inqs)} 笔询价"))
                            continue
                    elif (act_sub == 'B5' and deal_results is not None and not deal_results
                          and message.get('conversation_type') != 'group'
                          and all((bi.get('last_proposer') not in (None, speaker_tag_b)
                                   or any(bi['fields'].get(('counter_' if is_sent else '') + k) is not None for k in _OFFER_PRICE_KEYS))
                                  and bi['fields'].get('our_direction') in ('bid', 'ofr')
                                  and bi['fields'].get('our_direction_source') != 'default_bid'
                                  for bi in batch_inqs)):
                        for bi in batch_inqs:
                            anc_k_b = _field_anchor_key(state, bi['fields'])
                            anc_b = state['bond_anchors'].get(anc_k_b) if anc_k_b else None
                            _emit_oral_done_deal(
                                state,
                                bi,
                                anc_b,
                                message,
                                deal_results,
                                current_items,
                                raw_ln,
                                explicit_volume_wan=act_vol,
                            )
                            bi.pop('has_pending_ask', None)
                            current_items.append(copy.deepcopy(bi))
                            target_inquiry_ids.append(bi['inquiry_id'])
                            _link_message_entity(state, mid, bi['inquiry_id'])
                        state['recent_batch_inquiry_ids'] = []
                        if seg_rec is not None:
                            seg_rec.speech_act = 'PURE_CONFIRM'
                            seg_rec.target_refs.extend(target_inquiry_ids)
                            seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                        if 'MATCH_CONFIRM' not in intents:
                            intents.append('MATCH_CONFIRM')
                        attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量口头成交 {len(batch_inqs)} 笔询价"))
                        continue
            if cf_ancs or referenced:
                state['recent_batch_inquiry_ids'] = []
                state['recent_directed_quote_ids'] = []
            cf_cands: list[str] = []
            inq, anc, lvl, rsn = _resolve_target_context(
                state, line_message, ln, cf_ancs, [], [], reference=reference, cand_out=cf_cands
            )
            if constrained:
                active_hint = None
            if active_hint is not None and active_hint.get('target_ref'):
                href = str(active_hint['target_ref'])
                if cf_cands and href not in cf_cands:
                    if rep is not None:
                        rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:TARGET_NOT_CANDIDATE')
                    if 'ACK' not in intents:
                        intents.append('ACK')
                    continue
                hinq = next((i for i in state.get('inquiries', []) if i['inquiry_id'] == href), None)
                if hinq is not None:
                    inq = hinq
            speaker_tag = 'our' if is_sent else 'counter'
            # 跨券插话后的无引用拍板归属修正（如 R159-R163：我方询 A 且对手已报 A 盘口待我方确认，我方刚插发新券 B 尚无任何对手报价，紧接无券名无引用说 "这个要" / "给我吧"）：
            # 若 L5 栈顶询价是我方刚单方面挂出、对手尚无任何盘口的空对峙单，优先回切到焦点栈内最近一笔『对手已出有效盘口待我方确认』的在谈询价。
            if (
                lvl == 'L5_TEMPORAL_FOCUS'
                and inq is not None
                and (active_hint is None or not active_hint.get('target_ref'))
                and is_sent
                and act_sub in ('B1', 'B2', 'B4')
            ):
                top_f = inq['fields']
                top_cnt_empty = (
                    top_f.get('counter_yield_pct') is None
                    and top_f.get('counter_volume_wan') is None
                    and top_f.get('counter_net_price') is None
                    and top_f.get('counter_full_price') is None
                )
                if top_cnt_empty and inq.get('last_proposer') == 'our' and (anc is None or anc.get('book_source') != 'received'):
                    req_dir = 'ofr' if act_sub == 'B2' else ('bid' if act_sub == 'B1' else None)
                    by_iid = {i['inquiry_id']: i for i in _active_inquiries(state)}
                    for cand_iid in reversed(state.get('focus_inquiry_stack') or []):
                        if cand_iid == inq['inquiry_id'] or cand_iid not in by_iid:
                            continue
                        alt_i = by_iid[cand_iid]
                        alt_f = alt_i['fields']
                        alt_has_cnt = (
                            alt_f.get('counter_yield_pct') is not None
                            or alt_f.get('counter_volume_wan') is not None
                            or alt_f.get('counter_net_price') is not None
                            or alt_f.get('counter_full_price') is not None
                        )
                        if not alt_has_cnt or alt_i.get('last_proposer') == 'our':
                            continue
                        if req_dir and alt_f.get('our_direction') not in (None, '', req_dir):
                            continue
                        inq = alt_i
                        alt_ak = _field_anchor_key(state, alt_f)
                        anc = state['bond_anchors'].get(alt_ak) if alt_ak else None
                        rsn = f"跳过对手未响应的新挂单，归属对手已出盘口待确认的在谈询价 {inq['inquiry_id']}"
                        break
            # 应答语确认的是最近上文那句成交意向：上文只关联了唯一一张在谈询价时，确认对象就是它
            if forced_ack_confirm and not refs and ack_ruling is not None and ack_ruling[2]:
                ctx_inq = _inquiry_by_id(state, ack_ruling[2])
                if ctx_inq is not None and ctx_inq.get('status') not in ('filled',):
                    inq = ctx_inq
                    ctx_ak = _field_anchor_key(state, ctx_inq['fields'])
                    anc = state['bond_anchors'].get(ctx_ak) if ctx_ak else anc
                    lvl = 'L5_TEMPORAL_FOCUS'
                    rsn = f"应答语确认上文成交意向所指询价 {ctx_inq['inquiry_id']}"
            # DIR-P0-3：群聊中两段不同外部发言人的 received 消息（无我方参与且未点名本方机构），禁止拍板撮合为我方成交
            if _is_group_third_party_cross_match(state, line_message, inq, anc, raw_ln, identity_profile):
                gate_reasons.append('GROUP_THIRD_PARTY')
                if rep is not None:
                    rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                attribution_records.append(('NONE', '群聊外部第三方之间交互且无本方参与，不撮合为本方成交'))
                continue
            if refs and inq and _is_focus_closed(state, inq) and act_sub != 'B5':
                gate_reasons.append('DEAL_LOCKED')
                if 'ACK' not in intents:
                    intents.append('ACK')
                continue
            # B4 门控：last_proposer 不能是当前发言方，且对方已有有效报价或报量；否则降级为 ACK（零副作用）。
            # RULE-P1-4：若纯应答语命中对方发出的成交意向（含疑问式「还要吗？」被 QUESTION 门控未改 last_proposer），
            # 且目标询价已有有效价格与方向，则允许 B4 确认成交。
            forced_ack_from_opp_deal_intent = bool(
                forced_ack_confirm
                and isinstance(ack_src, dict)
                and ack_src.get('message_direction') in ('sent', 'received')
                and ack_src.get('message_direction') != direction
            )
            if act_sub == 'B4':
                opp_has_offer = False
                opp_ack_confirm_ok = False
                if inq is not None:
                    inf = inq['fields']
                    opp_has_offer = (
                        (inf.get('counter_yield_pct') is not None or inf.get('counter_volume_wan') is not None)
                        if is_sent
                        else (inf.get('yield_pct') is not None or inf.get('volume_wan') is not None)
                    )
                    if (forced_ack_from_opp_deal_intent and ack_ruling[2] == inq['inquiry_id']
                            and inq.get('status') == 'matched' and not inq.get('deal_locked')
                            and inq.get('updated_message_id') == ack_src.get('message_id')
                            and _business_date(ack_src) == _business_date(message) and not opp_has_offer):
                        # 尚无本日价量，仅记录异方明确应答，不能据此承接昨日盘口或直接核量。
                        inq['unpriced_ack_message_id'] = mid
                        inq['unpriced_proposal_message_id'] = ack_src['message_id']
                        inq['unpriced_ack_version'] = inq['version']
                    opp_ack_confirm_ok = bool(
                        forced_ack_from_opp_deal_intent
                        and not inq.get('deal_locked')
                        and inf.get('our_direction') in ('bid', 'ofr')
                        and inf.get('our_direction_source') != 'default_bid'
                        and any(
                            inf.get(k) is not None
                            for k in ('yield_pct', 'net_price', 'full_price', 'counter_yield_pct', 'counter_net_price', 'counter_full_price')
                        )
                    )
                if (inq is None
                        or inq['fields'].get('our_direction_source') == 'default_bid'
                        or (not opp_ack_confirm_ok and (inq.get('last_proposer') in (None, speaker_tag) or not opp_has_offer))):
                    if rep is not None:
                        rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                        seg_rec.add_consumed(0, len(seg_text_base), 'hold', seg_text_base)
                        if active_hint is not None:
                            rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:B4_GATE')
                    if 'ACK' not in intents:
                        intents.append('ACK')
                    live_fid = _pop_to_live(state)
                    if live_fid:
                        target_inquiry_ids.append(live_fid)
                        attribution_records.append(('L5_TEMPORAL_FOCUS', f"确认回复关联焦点询价 {live_fid}"))
                    continue

            already_filled_by_ticket = False
            recent_ticket_deal = None
            newly_created_from_quote = False
            if act_sub == 'B5' and not cf_ancs and not referenced and act_vol is None:
                # 一个独立成交回执紧跟口头复诵。不能因为同券另有只报了价的未完成询价，
                # 就在那个询价的旧价格上再建一笔无量成交，也不能冲减那张询价的量。
                mids = state.get('seen_message_ids') or []
                prior = [
                    d for d in _live_deals(state)
                    if len(mids) >= 2 and d.get('source_message_id') == mids[-2]
                    and d.get('confirmation_stage') == 'broker_ticket'
                ]
                if len(prior) > 1:
                    # 一句无量确认不能在数张回单中任选一张，也不能改写最后一笔的来源。
                    intents.append('ACK')
                    attribution_records.append(('NONE', '前一条有多笔成交，未指定其中一笔'))
                    continue
                if len(prior) == 1 and not prior[0].get('inquiry_id') and not deal_results:
                    d = prior[0]
                    fields = (inq or {}).get('fields') or {}
                    if inq is None or (
                        _deal_bond_same(fields, d['fields'])
                        and fields.get('our_direction') == d['fields'].get('our_direction')
                        and fields.get('volume_wan') is None and fields.get('counter_volume_wan') is None
                    ):
                        if deal_results is not None:
                            deal_results.append(copy.deepcopy(d))
                        current_items.append(copy.deepcopy(d))
                        _link_message_entity(state, mid, d['deal_id'])
                        intents.append('MATCH_CONFIRM')
                        attribution_records.append(('L5_TEMPORAL_FOCUS', '复诵上一条独立成交回执'))
                        if seg_rec is not None:
                            seg_rec.speech_act = 'PURE_CONFIRM'
                            seg_rec.target_refs.append(d['deal_id'])
                        continue
            if (act_sub == 'B5' and not cf_ancs and not referenced
                    and state.get('last_closed_stage') == 'broker_ticket'):
                last_cid = state.get('last_closed_inquiry_id')
                last_did = state.get('last_closed_deal_id')
                ticket = _deal_by_id(state, last_did)
                closed_inq = _inquiry_by_id(state, last_cid)
                gap = state.get('turn_seq', 0) - (state.get('last_closed_turn_seq') or 0)
                # 正式单与复诵之间可能单独重复报量。只有同一发送方、同量且没有新动作才可跨过该轮。
                repeated = False
                if ticket and gap == 2 and inq is None:
                    prior_mid = state['seen_message_ids'][-2]
                    prev = state.get('sources', {}).get(prior_mid) or {}
                    repeated = (
                        prev.get('sender_id') == message.get('sender_id')
                        and _num_close(parse_single_volume(str(prev.get('raw_text') or '').strip()),
                                       ticket['fields'].get('volume_wan'))
                    )
                if (closed_inq and ticket and (gap == 1 or repeated)
                        and (act_vol is None or _num_close(act_vol, ticket['fields'].get('volume_wan')))):
                    inq = closed_inq
                    recent_ticket_deal = ticket
                    already_filled_by_ticket = True
                    lvl = 'L5_TEMPORAL_FOCUS'
                    rsn = f"复诵确认上一轮正式成交单 {last_did}"
            if inq is None and anc is not None and act_sub == 'B5':
                filled_inq = next(
                    (
                        x for x in reversed(state['inquiries'])
                        if x.get('status') in ('filled', 'partial_filled', 'matched')
                        and _matches_anchor(x, anc)
                    ),
                    None,
                )
                if filled_inq is not None:
                    inq = filled_inq
                    already_filled_by_ticket = (filled_inq.get('status') == 'filled')
            if (
                anc is not None
                and not already_filled_by_ticket
                and act_sub in ('B1', 'B2', 'B3_TKN', 'B3_GVN', 'B4', 'B5', 'BROKER_HIT')
            ):
                last_book = next(
                    (q for q in reversed(state['quotes']) if q['quote_id'] == anc.get('last_quote_id')), None
                )
                inf = (inq or {}).get('fields') or {}
                side = (
                    'bid'
                    if act_sub in ('B2', 'B3_TKN') or (act_sub in ('B4', 'B5') and inf.get('our_direction') == 'ofr')
                    else 'ofr'
                )
                has_fresh = any(
                    inf.get(t) is not None for t in ('counter_yield_pct', 'counter_net_price', 'counter_full_price')
                )
                if not has_fresh and _blocked_price_leg(last_book, side, issues):
                    gate_reasons.append('NO_TARGET')
                    if not intents:
                        intents.append('ACK')
                    continue
            if inq is None and anc is not None and ((is_sent and act_sub in ('B1', 'B2')) or (not is_sent and act_sub in ('B3_TKN', 'B3_GVN'))):
                last_q = next((q for q in reversed(state['quotes']) if q['quote_id'] == anc.get('last_quote_id')), None)
                if is_sent and anc.get('mention_source') and anc['mention_source'] != mid:
                    terms = _mentioned_terms(state, anc)
                    if terms:
                        last_q = _mentioned_order(anc['mention_source'], terms)
                if last_q is not None:
                    if is_sent:
                        pref_dir = 'ofr' if act_sub == 'B2' else 'bid'
                    else:
                        # 对方 tkn(对方要) => 我方卖 ofr；对方 gvn(对方给) => 我方买 bid
                        pref_dir = 'ofr' if act_sub == 'B3_TKN' else 'bid'
                    inq = _open_or_update_inquiry_from_sent_quote(
                        state,
                        last_q,
                        line_message,
                        current_items,
                        preferred_direction=pref_dir,
                        append_to_current=False,
                    )
                    newly_created_from_quote = inq is not None and inq.get('created_message_id') == mid

            if inq is None:
                # P1-01a: 成交阶段已经结束后，无量价的「要 / tkn / taken / 继续要」记为同债券 bid 新询价单（不复制旧成交价量）
                post_deal_reopen_dir = None
                if (act_vol is None and not re.search(r'\d', ln)
                        and ((is_sent and act_sub in ('B1', 'B2')) or (not is_sent and act_sub in ('B3_TKN', 'B3_GVN')))):
                    if is_sent:
                        post_deal_reopen_dir = 'bid' if act_sub == 'B1' else 'ofr'
                    else:
                        post_deal_reopen_dir = 'ofr' if act_sub == 'B3_TKN' else 'bid'
                if post_deal_reopen_dir is not None:
                    live_day_deals = [d for d in _live_deals(state) if _deal_on_message_day(state, d, line_message)]
                    open_inqs_now = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
                    reopen_fields = None
                    if anc is not None and any(
                        _deal_bond_same(d.get('fields') or {}, anc) for d in live_day_deals
                    ):
                        reopen_fields = {
                            'bond_code': anc.get('bond_code'),
                            'market': anc.get('market'),
                            'bond_name': anc.get('bond_name'),
                            'tenor_raw': anc.get('tenor_raw'),
                        }
                    elif not open_inqs_now and live_day_deals:
                        unique_deal_bkeys = {
                            _bond_key((d.get('fields') or {}).get('bond_code'), (d.get('fields') or {}).get('bond_name'))
                            for d in live_day_deals
                        }
                        if len(unique_deal_bkeys) == 1:
                            df0 = live_day_deals[-1].get('fields') or {}
                            reopen_fields = {
                                'bond_code': df0.get('bond_code'),
                                'market': df0.get('market'),
                                'bond_name': df0.get('bond_name'),
                                'tenor_raw': df0.get('tenor_raw'),
                            }
                    if reopen_fields and (reopen_fields.get('bond_code') or reopen_fields.get('bond_name')):
                        new_iid = _alloc_id(state, 'inquiry', 'si')
                        new_inq = {
                            'inquiry_id': new_iid,
                            'business_quote_id': 'sqi-' + new_iid.split('-', 1)[1],
                            'entity_type': 'inquiry',
                            'version': 1,
                            'status': 'inquiring',
                            'created_message_id': mid,
                            'updated_message_id': mid,
                            'created_turn_seq': state.get('turn_seq', 0),
                            'updated_turn_seq': state.get('turn_seq', 0),
                            'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
                            'source_message_ids': [mid],
                            'related_quote_ids': [],
                            'created_by_our': is_sent,
                            'our_participated': is_sent,
                            'counterparty_sender_id': None if is_sent else line_message.get('sender_id'),
                            'last_proposer': 'our' if is_sent else 'counter',
                            'last_vol_proposer': None,
                            'firm_counter_yield_pct': None,
                            'fields': {
                                'bond_code': reopen_fields.get('bond_code'),
                                'market': reopen_fields.get('market'),
                                'bond_name': reopen_fields.get('bond_name'),
                                'tenor_raw': reopen_fields.get('tenor_raw'),
                                'our_direction': post_deal_reopen_dir,
                                'yield_pct': None,
                                'volume_wan': None,
                                'counter_yield_pct': None,
                                'counter_volume_wan': None,
                                'filled_volume_wan': 0.0,
                                'remaining_volume_wan': None,
                                'net_price': None,
                                'full_price': None,
                                'counter_net_price': None,
                                'counter_full_price': None,
                                'our_price_form': '收益率',
                                'counter_price_form': '收益率',
                                'exercise_flag': None,
                                'settlement_raw': None,
                                'our_account_raw': None,
                                'account_allocations': [],
                                'counterparty_institution_raw': message.get('counterparty_name'),
                                'counterparty_institution_from_session': bool(message.get('counterparty_name')),
                                'broker_raw': None,
                                'price_notation': 'ABSOLUTE',
                                'raw_price_token': None,
                            },
                        }
                        _enrich_inquiry_bid_ofr_highlight(new_inq)
                        state['inquiries'].append(new_inq)
                        _set_focus(state, new_iid)
                        current_items.append(copy.deepcopy(new_inq))
                        target_inquiry_ids.append(new_iid)
                        _link_message_entity(state, mid, new_iid)
                        if 'NEW_INQUIRY' not in intents:
                            intents.append('NEW_INQUIRY')
                        attribution_records.append(
                            ('L5_TEMPORAL_FOCUS', f"成交后无量价「{ln.strip()[:12]}」开同券 {post_deal_reopen_dir} 新询价 {new_iid}")
                        )
                        continue
                gate_reasons.append('NO_TARGET')
                if rep is not None:
                    rep.gate('NO_TARGET', speech_act='PURE_CONFIRM')
                    if active_hint is not None:
                        rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:TARGET_NOT_CANDIDATE')
                if 'ACK' not in intents:
                    intents.append('ACK')
                continue

            if already_filled_by_ticket:
                if recent_ticket_deal is not None and deal_results is not None and not deal_results:
                    recent_ticket_deal['updated_message_id'] = mid
                    _link_message_entity(state, mid, recent_ticket_deal['deal_id'])
                    deal_results.append(copy.deepcopy(recent_ticket_deal))
                    current_items.append(copy.deepcopy(recent_ticket_deal))
                current_items.append(copy.deepcopy(inq))
                target_inquiry_ids.append(inq['inquiry_id'])
                _link_message_entity(state, mid, inq['inquiry_id'])
                attribution_records.append((lvl, rsn))
                if seg_rec is not None:
                    seg_rec.speech_act = 'PURE_CONFIRM'
                    seg_rec.target_refs.append(inq['inquiry_id'])
                    seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                if 'MATCH_CONFIRM' not in intents:
                    intents.append('MATCH_CONFIRM')
                continue

            if act_sub in ('B5', 'BROKER_HIT', 'B1', 'B2', 'B3_TKN', 'B3_GVN'):
                if _is_focus_closed(state, inq):
                    # 重复确认不改已锁定询价的双方原条件，也不额外生成成交。
                    gate_reasons.append('DEAL_LOCKED')
                    intents.append('ACK')
                    continue
                if reject_confirmation(inq, act_vol, ln, unqualified=not cf_ancs and lvl == 'L5_TEMPORAL_FOCUS',
                                       unpriced_done=act_sub == 'B5'):
                    continue

            before_f = copy.deepcopy(inq['fields'])
            f = inq['fields']
            oral_gvn = bool(
                act_sub == 'B3_GVN' and not is_sent and not newly_created_from_quote
                and not issues and not gate_reasons and deal_results is not None and not deal_results
                and _gvn_accepts_our_single_bid(state, inq, line_message)
            )
            if act_sub == 'B5':
                # K5: 口头 done 只生成独立成交单；成交价量一律承接“对方最近一次有效提议”（2026-12-11 口径）：
                # 我方 done = 接受对手提议（我方槽对齐对手价量）；对手 done = 接受我方提议（对手槽对齐我方价量）。
                _align_oral_done(state, inq, is_sent, act_vol)
                if deal_results is not None and not deal_results:
                    _emit_oral_done_deal(
                        state,
                        inq,
                        anc,
                        line_message,
                        deal_results,
                        current_items,
                        raw_ln,
                        explicit_volume_wan=act_vol,
                        proposal=before_f,
                    )
                inq.pop('has_pending_ask', None)
                current_items.append(copy.deepcopy(inq))
                target_inquiry_ids.append(inq['inquiry_id'])
                _link_message_entity(state, mid, inq['inquiry_id'])
                attribution_records.append((lvl, rsn))
                if seg_rec is not None:
                    seg_rec.speech_act = 'PURE_CONFIRM'
                    seg_rec.target_refs.append(inq['inquiry_id'])
                    seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                if active_hint is not None and rep is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
                if 'MATCH_CONFIRM' not in intents:
                    intents.append('MATCH_CONFIRM')
                continue

            if act_sub == 'BROKER_HIT':
                cy = inq.get('firm_counter_yield_pct') if inq.get('firm_counter_yield_pct') is not None else f.get('counter_yield_pct')
                if cy is None and inq.get('last_proposer') == 'our' and not inq.get('has_pending_ask'):
                    # 对手明确拍板才承接已报的本方价。单报量不进入此分支，历史盘口不动。
                    cy = f.get('yield_pct')
                    if cy is not None:
                        f['counter_price_form'] = f.get('our_price_form') or '收益率'
                if cy is not None:
                    f['counter_yield_pct'] = cy
                    f['yield_pct'] = cy
                if act_vol is not None:
                    f['volume_wan'] = act_vol
                    f['counter_volume_wan'] = act_vol
                    f['remaining_volume_wan'] = max(0.0, act_vol - (f.get('filled_volume_wan') or 0.0))
                if not inq.get('counterparty_sender_id') and line_message.get('sender_id'):
                    inq['counterparty_sender_id'] = line_message.get('sender_id')
                inq['last_proposer'] = 'counter'
            elif is_sent and act_sub in ('B1', 'B2', 'B4'):
                # 我方成交用语隐含方向（给你/出给你/gvn=卖出；给我/要/点/拿/收/tkn=买入，B1 句一律是买入用语）
                # 与我方已明确的方向矛盾时：不拍板、不翻转，记 OUR_DIRECTION_CONFLICT（与对手侧 COUNTER_DIRECTION_CONFLICT 对称）
                our_implied = 'ofr' if act_sub == 'B2' else ('bid' if act_sub == 'B1' else None)
                our_dir_explicit = bool(
                    not newly_created_from_quote
                    and before_f.get('our_direction_source') != 'default_bid'
                    and before_f.get('our_direction') in ('bid', 'ofr')
                    and (inq.get('created_by_our') or before_f.get('yield_pct') is not None or before_f.get('volume_wan') is not None)
                )
                if our_implied and our_dir_explicit and before_f.get('our_direction') != our_implied:
                    _flag_our_direction_conflict(
                        issues, gate_reasons, intents, target_inquiry_ids, attribution_records, rep,
                        mid=mid, inq=inq, our_direction=before_f.get('our_direction'), implied=our_implied, ln=ln, lvl=lvl, state=state,
                    )
                    continue
                if act_sub == 'B1':
                    f['our_direction'] = 'bid'
                    f.pop('our_direction_source', None)
                    if (not newly_created_from_quote and anc and anc.get('book_source') == 'received'
                            and (before_f.get('our_direction') != 'bid' or (
                                before_f.get('our_direction_source') == 'default_bid'
                                and before_f.get('counter_market_quote_id') in (inq.get('related_quote_ids') or ())
                                and before_f['counter_market_quote_id'] == anc.get('last_quote_id')
                                and anc.get('last_quote_id') not in _closed_quote_ids(state)))):
                        dir_flipped = before_f.get('our_direction') == 'ofr'
                        if anc.get('ofr_yield_pct') is not None and (dir_flipped or f.get('counter_yield_pct') is None):
                            f['counter_yield_pct'] = anc['ofr_yield_pct']
                        if anc.get('ofr_volume_wan') is not None and (dir_flipped or f.get('counter_volume_wan') is None):
                            f['counter_volume_wan'] = anc['ofr_volume_wan']
                elif act_sub == 'B2':
                    f['our_direction'] = 'ofr'
                    f.pop('our_direction_source', None)
                    if not newly_created_from_quote and before_f.get('our_direction') != 'ofr' and anc is not None and anc.get('book_source') == 'received':
                        dir_flipped = before_f.get('our_direction') == 'bid'
                        if anc.get('bid_yield_pct') is not None and (dir_flipped or f.get('counter_yield_pct') is None):
                            f['counter_yield_pct'] = anc['bid_yield_pct']
                        if anc.get('bid_volume_wan') is not None and (dir_flipped or f.get('counter_volume_wan') is None):
                            f['counter_volume_wan'] = anc['bid_volume_wan']
                _accept_counter_terms(inq, newly_created_from_quote)
                if constrained and take_size is not None:
                    f['volume_wan'] = take_size
                    f['remaining_volume_wan'] = max(0, take_size - (f.get('filled_volume_wan') or 0))
                if act_sub == 'B4' and forced_ack_from_opp_deal_intent:
                    if f.get('counter_yield_pct') is None and f.get('yield_pct') is not None:
                        f['counter_yield_pct'] = f['yield_pct']
                        f['counter_price_form'] = f.get('our_price_form') or '收益率'
                    if f.get('counter_volume_wan') is None and f.get('volume_wan') is not None:
                        f['counter_volume_wan'] = f['volume_wan']
                inq['our_participated'] = True
            elif not is_sent and act_sub in ('B3', 'B4', 'B3_TKN', 'B3_GVN'):
                # 对方发言不改已有询价的我方方向：只在我方方向尚未由我方明确时才按 tkn/gvn/给你/给我 推导
                gvn_dir = 'ofr' if act_sub == 'B3_TKN' else ('bid' if act_sub == 'B3_GVN' else None)
                # 对手单字“点”可接受本方已有的明确报价；仅在缺少方向证据时用作买入动作词。
                if (act_sub == 'B3' and _strip_confirm_decor(ln) == '点'
                        and (not before_f.get('our_direction') or before_f.get('our_direction_source') == 'default_bid')):
                    gvn_dir = 'ofr'
                our_dir_explicit = bool(
                    before_f.get('our_direction') in ('bid', 'ofr')
                    and before_f.get('our_direction_source') != 'default_bid'
                    and (inq.get('created_by_our') or before_f.get('yield_pct') is not None or before_f.get('volume_wan') is not None)
                )
                if gvn_dir and our_dir_explicit and before_f.get('our_direction') != gvn_dir:
                    _remember_direction_conflict(state, mid)
                    issues.append({
                        'message_id': mid,
                        'code': 'COUNTER_DIRECTION_CONFLICT',
                        'inquiry_id': inq['inquiry_id'],
                        'our_direction': before_f.get('our_direction'),
                        'counter_implied_direction': gvn_dir,
                    })
                    gate_reasons.append('COUNTER_DIRECTION_CONFLICT')
                    if rep is not None:
                        rep.gate('COUNTER_DIRECTION_CONFLICT', speech_act='HOLD_CHAT')
                    if 'ACK' not in intents:
                        intents.append('ACK')
                    target_inquiry_ids.append(inq['inquiry_id'])
                    attribution_records.append((lvl, f"对手「{ln[:12]}」隐含的方向与我方已定方向 {before_f.get('our_direction')} 矛盾：不翻转、不拍板，记风险"))
                    continue
                if gvn_dir and not our_dir_explicit:
                    f['our_direction'] = gvn_dir
                    f.pop('our_direction_source', None)
                # 对手刚发了同券正式盘口又自己确认时，不用旧本方价覆盖其独立有效报价。
                # 保留双方各自的价格，正式回执仍须同券、同方向、同价型匹配。
                prev_ids = state.get('seen_message_ids') or []
                opposite = 'ofr' if f.get('our_direction') == 'bid' else 'bid'
                recent_offer = (
                    act_sub == 'B3' and inq.get('last_proposer') == 'counter'
                    and len(prev_ids) >= 2 and f.get('counter_market_source_message_id') == prev_ids[-2]
                    and inq.get('updated_message_id') == prev_ids[-2]
                    and _num_close(f.get('counter_market_' + opposite + '_yield_pct'), f.get('counter_yield_pct'))
                    and f.get('counter_market_quote_id') in (inq.get('related_quote_ids') or ())
                    and _num_close(inq.get('firm_counter_yield_pct'), f.get('counter_yield_pct'))
                    and (state.get('sources', {}).get(prev_ids[-2]) or {}).get('sender_id') == message.get('sender_id')
                )
                if not recent_offer:
                    _align_accepted_price(f, from_counter=False)
                if not recent_offer and f.get('volume_wan') is not None and (
                    f.get('counter_volume_wan') is None
                    or inq.get('last_vol_proposer') == 'our'
                ):
                    f['counter_volume_wan'] = f['volume_wan']
                    inq['last_vol_proposer'] = 'counter'
                if act_sub == 'B4' and forced_ack_from_opp_deal_intent:
                    if f.get('yield_pct') is None and f.get('counter_yield_pct') is not None:
                        f['yield_pct'] = f['counter_yield_pct']
                        f['our_price_form'] = f.get('counter_price_form') or '收益率'
                    if f.get('volume_wan') is None and f.get('counter_volume_wan') is not None:
                        f['volume_wan'] = f['counter_volume_wan']
                        f['remaining_volume_wan'] = max(0.0, f['volume_wan'] - (f.get('filled_volume_wan') or 0.0))
                if not inq.get('counterparty_sender_id') and line_message.get('sender_id'):
                    inq['counterparty_sender_id'] = line_message.get('sender_id')
                inq['last_proposer'] = 'counter'

            inq['status'] = 'matched'
            inq.pop('has_pending_ask', None)
            _enrich_inquiry_bid_ofr_highlight(inq)
            if not newly_created_from_quote:
                inq['version'] += 1
                inq['updated_message_id'] = mid
                inq['updated_turn_seq'] = state.get('turn_seq', 0)
                if mid not in inq['source_message_ids']:
                    inq['source_message_ids'].append(mid)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=inq,
                    before_fields=before_f,
                    after_fields=f,
                    attribution_level=lvl,
                    raw_tokens={},
                    message_id=mid,
                )
            if constrained:
                state['sources'][mid].pop('priced_take_blocked', None)
                state['sources'][mid]['priced_take_confirmed'] = {
                    'inquiry_id': inq['inquiry_id'], 'version': inq['version'],
                    'accepted_volume_wan': f.get('volume_wan'),
                }
            if oral_gvn:
                _emit_oral_done_deal(
                    state, inq, anc, line_message, deal_results, current_items, raw_ln, proposal=before_f,
                )
            else:
                _set_focus(state, inq['inquiry_id'])
            current_items.append(copy.deepcopy(inq))
            target_inquiry_ids.append(inq['inquiry_id'])
            _link_message_entity(state, mid, inq['inquiry_id'])
            attribution_records.append((lvl, rsn))
            if seg_rec is not None:
                seg_rec.speech_act = 'PURE_CONFIRM'
                seg_rec.target_refs.append(inq['inquiry_id'])
                seg_rec.written_fields.extend([k for k in ('our_direction', 'yield_pct', 'volume_wan', 'counter_yield_pct', 'counter_volume_wan') if f.get(k) != before_f.get(k)])
                seg_rec.last_proposer = inq.get('last_proposer')
                seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
            if active_hint is not None and rep is not None:
                rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
            if 'MATCH_CONFIRM' not in intents:
                intents.append('MATCH_CONFIRM')
            continue

        # 先保留完整券名和券码，再识别账户、交割，最后分配余下的数量、价格、方向。
        # 注意：masked 直接建立在等长空白遮罩后的 ln_work 上，所有下标与 seg_text_base 严格 1:1 对齐！
        masked = list(ln_work)

        def mask_span(a: int, b: int, kind: str | None = None, val=None, *, field: str | None = None, side: str | None = None) -> None:
            for idx in range(max(0, a), min(len(masked), b)):
                masked[idx] = ' '
            if seg_rec is not None and kind:
                seg_rec.add_consumed(a, b, kind, val, field=field, side=side)

        reserved_identity = _instrument_spans(ln_work)
        for a, b in reserved_identity:
            mask_span(a, b)

        # 时间戳、期限、托管账号、清算及产品户不能挪用标的中的字符。
        for tm in re.finditer(r'(?<![0-9])\d{1,2}:\d{2}(?::\d{2})?(?![0-9])|(?<![0-9])\d{10,16}(?![0-9])', ''.join(masked)):
            t_kind = 'time' if ':' in tm.group(0) else 'account'
            mask_span(tm.start(), tm.end(), t_kind, tm.group(0))
        for ten_m in list(TENOR_TOKEN_RE.finditer(''.join(masked))):
            mask_span(ten_m.start(), ten_m.end(), 'tenor', ten_m.group(0))
        for mat_m in list(re.finditer(r'(?:到期日|行权日)\s*[:：]?\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}', ''.join(masked))):
            mask_span(mat_m.start(), mat_m.end(), 'tenor', mat_m.group(0))

        settlement_raw = None
        sm = SETTLEMENT_TOKEN_RE.search(''.join(masked))
        if sm:
            settlement_raw = re.sub(r'\s+', '', sm.group(0)).upper()
            mask_span(sm.start(), sm.end(), 'settlement', settlement_raw)
        else:
            # 确定性修改清算（「改清算明天」「清算改为今天」「交割改到T+1」）：新值写入清算要素
            smod = re.search(
                r'(?:改(?:清算|交割)(?:为|成|到)?|(?:清算|交割)\s*(?:改为|改成|改到|更正为))\s*'
                r'(今天|明天|后天|[Tt]\s*\+\s*[0-2]|\+[0-2]|\d{1,2}\.\d{1,2}|\d{4})(?!\d)',
                ''.join(masked),
            )
            if smod:
                settlement_raw = re.sub(r'\s+', '', smod.group(1)).upper()
                if re.fullmatch(r'\d{4}', settlement_raw):
                    settlement_raw = settlement_raw[:2] + '.' + settlement_raw[2:]
                if settlement_raw[0].isdigit() and not resolve_delivery_date(settlement_raw, message.get('message_time')):
                    settlement_raw = None
                mask_span(smod.start(), smod.end(), 'settlement', settlement_raw)

        for metadata in _PROTECTED_NUMBER.finditer(''.join(masked)):
            if not re.match(r'产品|账户|户名', metadata[0]) or not ACCOUNT_KEYWORDS_RE.search(metadata[0]):
                mask_span(*metadata.span())

        accounts_found = []
        standalone = _standalone_product(message.get('raw_text') or '') if (
            not reserved_identity and is_sent and message.get('source_text_complete') is not False
            and norm_spot_text(message.get('raw_text') or '').strip() == ln.strip()
        ) else None
        if standalone and (referenced or sum(not _is_focus_closed(state, x)
                                             for x in _active_inquiries(state)) == 1):
            accounts_found.append(standalone)
            mask_span(0, len(masked), 'account', standalone)
        for am in list(ACCOUNT_KEYWORDS_RE.finditer(''.join(masked))):
            if not re.search(r'MTN|PPN|SCP|CP|CD|永续|二级', am.group(0), re.I):
                accounts_found.append(am.group(0).strip())
                mask_span(am.start(), am.end(), 'account', am.group(0).strip())
        for gm in list(re.finditer(r'(?:(?<=放)|(?<=放在))\s*([A-Za-z\u4e00-\u9fff][A-Za-z0-9\u4e00-\u9fff\-（）()]{0,18}?\d+\s*号)', ''.join(masked))):
            if not re.search(r'MTN|PPN|SCP|CP|CD|永续|二级', gm.group(1), re.I):
                accounts_found.append(gm.group(1).strip())
                mask_span(gm.start(1), gm.end(1), 'account', gm.group(1).strip())
        account_raw = ' / '.join(dict.fromkeys(accounts_found)) if accounts_found and is_sent else None
        if accounts_found and not reserved_identity and not is_sent and not re.search(r'\d|bid|ofr|买|卖|出|收|给', ''.join(masked), re.I):
            gate_reasons.append('HOLD_CHAT')
            if 'ACK' not in intents:
                intents.append('ACK')
            continue

        # 还原保留段，已知别名和新券必须在同一坐标上比较。优先完整标的。
        for a, b in reserved_identity:
            masked[a:b] = ln_work[a:b]
        pre_alias_text = ''.join(masked)
        explicit_ancs, anc_spans = _match_explicit_bonds_in_text(state, pre_alias_text)
        raw_code, raw_mkt, raw_name, raw_spans = _extract_new_bond_from_line(pre_alias_text)
        if raw_code and BOND_CODE_FULL_RE.search(pre_alias_text):
            explicit_ancs = [a for a in explicit_ancs if a.get('bond_code') in (None, raw_code)
                             and a.get('market') in (None, raw_mkt)]
            if not explicit_ancs:
                anc_spans = []
        if explicit_ancs and raw_name and not _find_anchor_key(state, raw_code, raw_name):
            conflicting = [a for a in explicit_ancs if _bond_identity_conflict(raw_name, a.get('bond_name'))]
            if conflicting and len(conflicting) == len(explicit_ancs):
                explicit_ancs, anc_spans = [], []
        for sp in anc_spans:
            tok_b = pre_alias_text[sp[0]:sp[1]]
            b_kind = 'bond_code' if re.match(r'^\d{6,9}', tok_b) else 'bond_name'
            mask_span(sp[0], sp[1], b_kind, tok_b)

        cur_before_new = ''.join(masked)
        new_code, new_mkt, new_name, new_spans = _extract_new_bond_from_line(cur_before_new)
        for sp in new_spans:
            tok_nb = cur_before_new[sp[0]:sp[1]]
            nb_kind = 'bond_code' if re.match(r'^\d{6,9}', tok_nb) else 'bond_name'
            mask_span(sp[0], sp[1], nb_kind, tok_nb)
        # 清理空括号如 "( .SH )"（用等长空格替换，保持下标 1:1）
        work_s = re.sub(
            r'\(\s*(?:\.(?:SH|SZ|IB|BJ))?\s*\)',
            lambda m_p: ' ' * (m_p.end() - m_p.start()),
            ''.join(masked),
        )
        masked = list(work_s)

        if (new_code or new_name) and explicit_ancs:
            # 只报了券码、券名被已知的无码锚点命中（如对手先发「24蚌高01 1.99/1.97」，我方再发「253638.SH 24蚌高01 2.00 bid」）：
            # 把券名补回来，并沿用该锚点（含对手盘口），不再丢掉券名
            if new_code and not new_name and len(explicit_ancs) == 1 and not explicit_ancs[0].get('bond_code') and explicit_ancs[0].get('bond_name'):
                new_name = explicit_ancs[0]['bond_name']
            if not any(
                (new_code and a.get('bond_code') == new_code) or (new_name and a.get('bond_name') == new_name)
                for a in explicit_ancs
            ):
                explicit_ancs = []

        # 预先识别净价/全价带关键字表达式（如 "净价99.11"、"全价102.83"、"83全价bid"），遮罩以免其数字被误作数量或收益率尾数
        pre_price_form_info = extract_price_form_token(''.join(masked))
        if pre_price_form_info is not None:
            pf_a, pf_b = pre_price_form_info['span']
            for idx_pf in range(max(0, pf_a), min(len(masked), pf_b)):
                masked[idx_pf] = ' '

        # 阶段3：旧量、新量和加总分项全部遮罩。只有最终数量参与写入。
        volume_wan = raw_vol_token = vol_span = None
        size_evidence = ''.join(masked)
        volume_text = re.sub(r'(?<![A-Za-z])(?:bid|ofr|offer)(?=\d)', lambda m: ' ' * len(m[0]), size_evidence, flags=re.I)
        # 多券引用已用对侧可执行价唯一选档。尾数即使以 00 结尾也不能再作第二笔量。
        # 只遮罩数量扫描的副本，下面的收益率还原仍使用完整原位数字。
        if (reference or {}).get('resolved_offer_id'):
            take = _QUOTED_TAKE.fullmatch(volume_text)
            if take and take[1]:
                volume_text = ' ' * take.end(1) + volume_text[take.end(1):]
        size_spans, invalid_size, old_size, delta_sign = _spot_size_terms(
            volume_text, priced_quote=bool((raw_code or new_code or explicit_ancs)
                                           and _EXPLICIT_QUOTE_DIR_RE.search(ln)
                                           and (not is_sent or re.fullmatch(
                                               r'\s*(?:bid|ofr|offer|买入|卖出)\s*'
                                               r'(?:\d{1,2}\.\d+%?\s+\d{3,5}(?:\.00)?|\d{3,5}(?:\.00)?\s+\d{1,2}\.\d+%?)\s*',
                                               volume_text, re.I))),
            cash_offer=bool(is_sent and pre_price_form_info),
        )
        if invalid_size:
            issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
            gate_reasons.append('DEAL_VOLUME_CONFLICT')
            state['sources'][mid]['invalid_terms'] = True
            # 首次明确报出一只券的独立价格时保留价格，非法数量不参与报价或后续确认。
            bad = amount_expression_spans(volume_text, domain='spot')[1]
            if (is_sent and new_code and not explicit_ancs and not referenced and not size_spans and len(bad) == 1
                    and _EXPLICIT_QUOTE_DIR_RE.search(ln) and not _LOT_ACTION_RE.search(ln)
                    and re.fullmatch(rf'{AMOUNT_NUMBER_PATTERN}\s*{AMOUNT_UNIT_PATTERN}', volume_text[slice(*bad[0])], re.I)
                    and re.search(r'(?<![\d.])\d{1,2}\.\d+', volume_text[:bad[0][0]] + ' ' + volume_text[bad[0][1]:])):
                mask_span(*bad[0])
            else:
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                continue
        size_parts = []
        if size_spans:
            for a, b, _, _ in size_spans:
                mask_span(a, b)
            a, b, volume_wan, size_parts = size_spans[-1]
            vol_span = a, b
            raw_vol_token = size_evidence[a:b]
            if re.search(r'[kKeEwW+]', raw_vol_token):
                shorthands.append({
                    'raw_token': raw_vol_token, 'resolved_value': volume_wan, 'unit': '万元',
                    'kind': 'SPOT_VOLUME', 'anchor_yield_pct': None,
                    'explanation': f"现券数量简写 '{raw_vol_token}' 换算为 {volume_wan:g} 万元",
                })

        # 阶段4：提取价格表达式（估值+BP / 净价 / 全价 / 标准小数收益率 / 非规范性 2~4 位尾数 / 整数收益率）
        cur_s = ''.join(masked)
        val_bp_m = re.search(r'估值\s*([+-])\s*(\d+(?:\.\d+)?)\s*(?:bp)?', cur_s, re.I)
        dual_broker_m = re.search(
            r'ofr(?:好到|退到|在)?\s*(\d+\.\d+).*?(?:你|你们|您)\s*bid\s*(\d+\.\d+)',
            cur_s,
            re.I,
        )
        # S4 / FR-02.2 / FR-06.1：对手话里单独的「你/你们/您 Bid 2.64 / 华夏理财 Bid 2.64 / 你Ofr 2.30」是替我方报的价，写我方价；
        # 对手价仍按 K3 取盘口对侧。不带价格的「你bid多少/你bid吗」不匹配。
        you_side_m = None
        if not is_sent and dual_broker_m is None:
            you_side_m = re.search(r'(?:你|你们|您)\s*(?:的\s*)?(bid|ofr|offer)\s*[:：]?\s*(\d+\.\d+)(?![0-9])', cur_s, re.I)
            if you_side_m is None:
                own_pat_ys = _own_identity_name_regex(identity_profile)
                if own_pat_ys:
                    ln_work_masked_ext = cur_s
                    for ex_tok in sorted((_as_profile(identity_profile).get('external_lookalikes') or ()), key=len, reverse=True):
                        if ex_tok and ex_tok in ln_work_masked_ext:
                            ln_work_masked_ext = ln_work_masked_ext.replace(ex_tok, ' ' * len(ex_tok))
                    you_side_m = re.search(
                        rf'(?:{own_pat_ys})\s*(?:的\s*)?(bid|ofr|offer)\s*[:：]?\s*(\d+\.\d+)(?![0-9])',
                        ln_work_masked_ext,
                        re.I,
                    )

        decimal_yields: list[float] = []
        decimal_yield_spans: list[tuple[int, int]] = []
        explicit_int_token = None
        explicit_int_span: tuple[int, int] | None = None
        explicit_int_exercise = None
        if not val_bp_m and pre_price_form_info is None:
            for ym in re.finditer(r'(?<![0-9.])(\d+\.\d+)\*{0,2}%?', cur_s):
                yv = float(ym.group(1))
                if 0.3 <= yv <= 15.0:
                    decimal_yields.append(yv)
                    decimal_yield_spans.append(ym.span())
            if not decimal_yields:
                eim = EXPLICIT_INTEGER_YIELD_RE.search(cur_s)
                if eim:
                    yv_int = float(eim.group(1))
                    if 0.5 <= yv_int <= 12.0:
                        decimal_yields.append(yv_int)
                        decimal_yield_spans.append(eim.span())
                        explicit_int_token = eim.group(0).strip()
                        explicit_int_span = eim.span()
                        explicit_int_exercise = eim.group(2) or eim.group(3)

        digit_tokens: list[str] = []
        digit_token_spans: list[tuple[int, int]] = []
        if not val_bp_m and pre_price_form_info is None and not decimal_yields:
            for dm in re.finditer(r'(?<![0-9.])(\d{2,4})(?![0-9.%号])', cur_s):
                digit_tokens.append(dm.group(1))
                digit_token_spans.append(dm.span())

        # 方案A：在执行单券 L1~L5 归属前，先检测是否为「模糊/品种宽口径寻券」
        if not (new_code or new_name) and not explicit_ancs and same_message_anchor is None:
            fuzzy_spec = _parse_fuzzy_inquiry_utterance(ln, direction)
            if fuzzy_spec is not None:
                sfi_id = _alloc_id(state, 'fuzzy_inquiry', 'sfi')
                sfi_entity = {
                    'fuzzy_inquiry_id': sfi_id,
                    'entity_type': 'fuzzy_inquiry',
                    'version': 1,
                    'status': 'open',
                    'created_message_id': mid,
                    'updated_message_id': mid,
                    'source_message_ids': [mid],
                    'sender_id': message.get('sender_id'),
                    'message_direction': direction,
                    'candidate_quote_ids': [],
                    'derived_inquiry_ids': [],
                    'fields': fuzzy_spec,
                }
                state.setdefault('fuzzy_inquiries', []).append(sfi_entity)
                state['active_fuzzy_inquiry_id'] = sfi_id
                state['focus_inquiry_id'] = None
                if fuzzy_results is not None:
                    fuzzy_results.append(copy.deepcopy(sfi_entity))
                current_items.append(copy.deepcopy(sfi_entity))
                if target_fuzzy_inquiry_ids is not None and sfi_id not in target_fuzzy_inquiry_ids:
                    target_fuzzy_inquiry_ids.append(sfi_id)
                _link_message_entity(state, mid, sfi_id)
                if seg_rec is not None:
                    seg_rec.speech_act = 'QUOTE_PROPOSE'
                    seg_rec.target_refs.append(sfi_id)
                    seg_rec.written_fields.append('category')
                if 'FUZZY_INQUIRY' not in intents:
                    intents.append('FUZZY_INQUIRY')
                attribution_records.append((
                    'NEW_FUZZY_INQUIRY',
                    f"新建模糊询盘 {sfi_id}（品种:{fuzzy_spec['category']} / 寻{fuzzy_spec['seeking_side']}）",
                ))
                continue

        ask_ofr_m = _ASK_OFR_PRICE.search(cur_s)
        our_bid_m = re.search(r'(?:我(?:方)?|实际)\s*bid(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)|(?<![A-Za-z])bid(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', cur_s, re.I)
        ask_bid_m = _ASK_BID_PRICE.search(cur_s)
        our_ofr_m = re.search(r'(?:我(?:方)?|实际)\s*(?:ofr|offer)(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)|(?<![A-Za-z])(?:ofr|offer)(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', cur_s, re.I)

        # 先做 L1~L5 上下文目标归属
        cand_refs_line: list[str] = []
        target_inq, target_anc, attr_level, attr_reason = None, None, 'NEW_ENTITY', '新建债券询价/报价'
        tranche = None
        if (is_sent and not referenced and not (new_code or new_name or explicit_ancs or same_message_anchor)
                and not decimal_yields and not digit_tokens and not line_had_conditional_stripped):
            tranche = _tranche_offer(state, volume_wan, ln)
        if tranche:
            target_inq = _inquiry_by_id(state, tranche['inquiry_id'])
            tf = tranche['fields']
            tk = _field_anchor_key(state, tf)
            target_anc = state['bond_anchors'].get(tk)
            attr_level, attr_reason = 'L5_TEMPORAL_FOCUS', '本方在上一笔分笔确认后明确续报不同数量'
        elif new_code or new_name:
            existing_k = _find_anchor_key(state, new_code, new_name, new_mkt)
            if existing_k:
                target_anc = state['bond_anchors'][existing_k]
                target_inq, target_anc, attr_level, attr_reason = _resolve_target_context(
                    state, message, ln, [target_anc], decimal_yields, digit_tokens, reference=reference, cand_out=cand_refs_line
                )
            else:
                # R4: 即使尚未在 bond_anchors 升级，若同名无码询价已在谈也直接关联
                for cand_i in reversed(_active_inquiries(state)):
                    if not _is_focus_closed(state, cand_i) and _inquiry_matches_bond(cand_i, new_code, new_name, new_mkt):
                        target_inq = cand_i
                        attr_level = 'L1_EXPLICIT_BOND'
                        attr_reason = f"显式提及债券匹配在谈询价 {cand_i['inquiry_id']}"
                        cand_refs_line.append(cand_i['inquiry_id'])
                        break
                if target_inq is None:
                    act_now = _active_inquiries(state)
                    if len(act_now) == 1 and not act_now[0]['fields'].get('bond_code') and not act_now[0]['fields'].get('bond_name'):
                        target_inq = act_now[0]
                        attr_level = 'L3_UNIQUE_ACTIVE'
                        attr_reason = f"补全待指定现券询价 {target_inq['inquiry_id']}"
        elif not explicit_ancs and same_message_anchor is not None:
            target_anc = same_message_anchor
            for cand_inq in reversed(_active_inquiries(state)):
                if _matches_anchor(cand_inq, same_message_anchor):
                    target_inq = cand_inq
                    break
            attr_level = 'L1_EXPLICIT_BOND'
            attr_reason = f"同消息指定债券 {same_message_anchor.get('bond_code') or ''} {same_message_anchor.get('bond_name') or ''}".strip()
        else:
            # 紧接刚成交轮次的纯户名补充（如 R170 "西藏111"）或交割说明（如 R238 "明天做"）优先关联刚结案的那笔询价
            is_post_deal_supplement = bool(
                not explicit_ancs
                and not referenced
                and state.get('last_closed_inquiry_id')
                and state.get('last_closed_turn_seq') == state.get('turn_seq', 0) - 1
                and not decimal_yields
                and not digit_tokens
                and volume_wan is None
                and pre_price_form_info is None
                and not val_bp_m
                and (
                    (is_sent and account_raw)
                    or re.fullmatch(r'(?:今天|明天|后天)(?:做|交割|清算)?', _strip_confirm_decor(ln))
                )
            )
            if is_post_deal_supplement:
                last_cid = state.get('last_closed_inquiry_id')
                target_inq = next((x for x in reversed(state['inquiries']) if x.get('inquiry_id') == last_cid), None)
                if target_inq is not None:
                    anc_k_c = _field_anchor_key(state, target_inq['fields'])
                    target_anc = state['bond_anchors'].get(anc_k_c) if anc_k_c else None
                    attr_level = 'L5_TEMPORAL_FOCUS'
                    attr_reason = f"成交后补充要素关联刚结案询价 {last_cid}"
                else:
                    target_inq, target_anc, attr_level, attr_reason = _resolve_target_context(
                        state, message, ln, explicit_ancs, decimal_yields, digit_tokens, reference=reference, cand_out=cand_refs_line
                    )
            else:
                target_inq, target_anc, attr_level, attr_reason = _resolve_target_context(
                    state, message, ln, explicit_ancs, decimal_yields, digit_tokens, reference=reference, cand_out=cand_refs_line,
                    volume_reply=volume_wan is not None and not referenced and not settlement_raw and not account_raw,
                    has_price_expr=bool(val_bp_m or pre_price_form_info),
                )

        # 点名了已成交的券，或者会话里只剩这一笔成交、没有别的未结案询价时，
        # 把成交门闩带回来。「2.01 3000」不能因此另开询价。还有别的未结案询价且没点名时不抢焦点。
        if target_inq is None and is_sent:
            if new_code or new_name:
                lock_bkey = _bond_key(new_code, new_name)
            elif len(explicit_ancs) == 1:
                lock_bkey = _bond_key(explicit_ancs[0].get('bond_code'), explicit_ancs[0].get('bond_name'))
            else:
                live_deals = _live_deals(state)
                open_inqs = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
                lock_bkey = None
                if len(live_deals) == 1 and not open_inqs:
                    live_fields = live_deals[0].get('fields') or {}
                    lock_bkey = _bond_key(live_fields.get('bond_code'), live_fields.get('bond_name'))
            locked_inq = _locked_inquiry_for_bond(state, lock_bkey)
            if (locked_inq is not None and _inquiry_on_message_day(state, locked_inq, message) and (
                    not raw_mkt or not raw_code or locked_inq['fields'].get('market') in (None, raw_mkt))):
                target_inq = locked_inq
                if attr_level == 'NEW_ENTITY':
                    attr_level = 'L5_TEMPORAL_FOCUS'
                    attr_reason = f"成交后门闩指向已成交询价 {locked_inq['inquiry_id']}"

        if seg_rec is not None:
            if not cand_refs_line:
                cand_refs_line = [i['inquiry_id'] for i in _active_inquiries(state) if not _is_focus_closed(state, i)][-5:]
            seg_rec.candidate_refs = list(dict.fromkeys(cand_refs_line))[:6]

        our_dir, speaker_side = _detect_direction(ln, direction, identity_profile=identity_profile)
        if retreat:
            # 本方退价后再出是独立卖盘。只取原券和收益率锚点，不能改动原询价与成交。
            target_anc, volume_wan = retreat[1:]
            our_dir = speaker_side = 'ofr'
            target_inq = None
            new_code, new_name, new_mkt = (target_anc.get(k) for k in ('bond_code', 'bond_name', 'market'))
            attr_level, attr_reason = 'L1_EXPLICIT_BOND', '唯一命中原成交，按本方退价后重新出券'
        elif referenced and not _NEW_INQUIRY_VOLUME_RE.search(ln):
            # 口头成交与正式回单的消息引用锁定成交本身，包括跨日后的历史询价。
            cited = _reply_targets_deal(state, line_message)
            if cited is not None and (volume_wan is not None or settlement_raw or _PRODUCT_CHANGE_RE.search(ln)):
                cf = cited['fields']
                if ((raw_code and raw_code != cf.get('bond_code')) or (raw_mkt and raw_mkt != cf.get('market'))
                        or (raw_name and _bond_identity_conflict(raw_name, cf.get('bond_name')))):
                    issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
                    gate_reasons.append('DEAL_LOCKED')
                    continue
                target_inq = _ledger_inquiry(state, cited.get('inquiry_id'))
                target_anc = cf
                attr_level, attr_reason = 'L2_REPLY_REFERENCE', '按成交消息引用锁定原单'
        if old_size is not None or delta_sign:
            # 增减和旧量校验只允许一个可核实的原量，不能使用另一个交易方的市场量。
            target_deal = (_reply_targets_deal(state, line_message) if referenced else
                           _deal_for_inquiry(state, target_inq) if target_inq else _unique_amend_deal(state, line_message))
            base = (target_deal or target_inq or {}).get('fields') or {}
            base_size = base.get('volume_wan' if target_deal or is_sent else 'counter_volume_wan')
            if base_size is not None and delta_sign:
                volume_wan = float(Decimal(str(base_size)) + delta_sign * Decimal(str(volume_wan)))
                size_parts = []
            if (base_size is None or volume_wan <= 0 or (old_size is not None and not _num_close(base_size, old_size))
                    or (not referenced and not (new_code or new_name or explicit_ancs)
                        and sum(not _is_focus_closed(state, i) for i in _active_inquiries(state)) > 1)):
                issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
                gate_reasons.append('DEAL_VOLUME_CONFLICT')
                state['sources'][mid]['invalid_terms'] = True
                intents.append('CHAT')
                continue
        if is_sent and _strip_confirm_decor(ln) == '拿' and our_dir is None:
            our_dir, speaker_side = 'bid', 'bid'
        if our_dir is None and _NEW_INQUIRY_VOLUME_RE.search(ln):
            if re.search(r'(?:继续|还|再)?(?:要|收|拿|买)|(?<![A-Za-z])(?:tkn|taken)(?![A-Za-z])', ln, re.I):
                our_dir = 'bid' if is_sent else 'ofr'
                speaker_side = 'bid'
            elif re.search(r'(?:继续|还|再)?(?:出|卖)|(?<![A-Za-z])(?:gvn|given)(?![A-Za-z])', ln, re.I):
                our_dir = 'ofr' if is_sent else 'bid'
                speaker_side = 'ofr'
        if (is_sent and not retreat and not referenced and target_inq is None and target_anc and digit_tokens
                and not target_anc.get('mention_source') and (new_code or new_name or explicit_ancs)):
            recent_bond = _sent_bond_anchor(state, message)
            if (recent_bond and _bond_key(target_anc.get('bond_code'), target_anc.get('bond_name')) == recent_bond['bond_key']
                    and target_anc.get('market') in (None, recent_bond.get('market'))
                    and (not raw_code or raw_code == recent_bond.get('bond_code'))
                    and (not BOND_CODE_FULL_RE.search(pre_alias_text) or raw_mkt == recent_bond.get('market'))):
                target_anc = recent_bond
        if seg_rec is not None and our_dir is not None:
            for dm_kw in re.finditer(r'(?<![A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])|挂卖|买入|卖出|(?<![充查])收|(?<![退发])出|给我|给你|点|拿|要', seg_text_base, re.I):
                seg_rec.add_consumed(dm_kw.start(), dm_kw.end(), 'direction', our_dir)
                break
        if seg_rec is not None:
            ex_m = re.search(r'行权|到期', seg_text_base)
            if ex_m:
                seg_rec.add_consumed(ex_m.start(), ex_m.end(), 'exercise', ex_m.group(0))

        anchor_ref_y = _anchor_reference_yield(
            target_anc,
            prefer_side=our_dir or (target_inq['fields'].get('our_direction') if target_inq else None),
        )
        if anchor_ref_y is None and target_inq is not None:
            anchor_ref_y = target_inq['fields'].get('yield_pct') or target_inq['fields'].get('counter_yield_pct')
        if anchor_ref_y is None and digit_tokens and is_sent:
            anchor_ref_y = _mention_price(state, target_anc, our_dir)
        shorthand_cap_bp: float | None = 45.0
        referenced_target = bool(
            reference
            and reference.get('has_reference')
            and target_anc is not None
            and (attr_level == 'L2_REPLY_REFERENCE' or target_anc.get('bond_key') in ref_bkeys)
        )
        if referenced_target and digit_tokens and not retreat:
            ref_anchor_y = _reference_price_for_anchor(reference, target_anc)
            if ref_anchor_y is not None:
                anchor_ref_y = ref_anchor_y
            if anchor_ref_y is not None:
                shorthand_cap_bp = None
        if availability:
            rate = availability['rate']
            anchor_ref_y = _availability_anchor(state, line_message, target_inq, target_anc, refs)
            asked = float(rate) if '.' in rate else resolve_shorthand_yield(rate, anchor_ref_y)
            if (anchor_ref_y is None or asked is None or not 0.3 <= asked <= 15 or volume_wan is not None
                    or not (decimal_yields or digit_tokens) or (reference or {}).get('diverged')
                    or abs(asked - anchor_ref_y) > 0.45):
                gate_reasons.append('QUESTION')
                intents.append('CHAT')
                if rep is not None:
                    rep.gate('QUESTION', speech_act='QUESTION')
                continue
            our_dir, speaker_side = ('bid' if is_sent else 'ofr'), 'bid'
            if seg_rec is not None:
                seg_rec.add_consumed(availability.end('rate'), availability.end(), 'direction', our_dir)

        # 用目标锚点/询价已有的净价/全价重新解析 2 位净价/全价简写（如 "83全价bid" 在已有 102.xx 全价上下文时还原为 102.83）
        price_form_detected = None
        net_price = None
        full_price = None
        if pre_price_form_info is not None:
            anc_net = (target_inq['fields'].get('net_price') if target_inq else None) or (target_anc or {}).get('net_price')
            anc_full = (target_inq['fields'].get('full_price') if target_inq else None) or (target_anc or {}).get('full_price')
            pf_resolved = extract_price_form_token(ln_work, anchor_net=anc_net, anchor_full=anc_full) or pre_price_form_info
            price_form_detected = pf_resolved['price_form']
            if price_form_detected == '净价':
                net_price = pf_resolved['value']
            elif price_form_detected == '全价':
                full_price = pf_resolved['value']
            if seg_rec is not None:
                pf_s, pf_e = pf_resolved['span']
                seg_rec.add_consumed(pf_s, pf_e, 'net_price', pf_resolved['value'])
            # 首轮现金报价旁的裸百分比可能只是参考值，仍由模型校验。明确标注的收益率、
            # 已归属到在谈询价的并列报盘才可随本侧现金价一起承接。
            if not val_bp_m:
                for ym in re.finditer(r'(?<![0-9.])(\d+\.\d+)\*{0,2}%?', cur_s):
                    if re.search(r'估值|票面|中债|中证', cur_s[:ym.start()]):
                        continue
                    labeled = re.search(r'(?:收益率|YTM|行权|到期)\s*[:：]?\s*$', cur_s[:ym.start()], re.I)
                    if (labeled or re.match(r'\s*(?:行权|到期)', cur_s[ym.end():])
                            or (target_inq is not None and ym[0].endswith('%'))):
                        yv = float(ym.group(1))
                        if 0.3 <= yv <= 15.0:
                            decimal_yields.append(yv)
                            decimal_yield_spans.append(ym.span())

        yield_pct = None
        counter_override_y = None
        price_notation = None
        raw_price_token = None
        adopted_yield_span: tuple[int, int] | None = None
        reaffirmed = False
        adopted_yield_kind = 'yield'
        pending_unanchored_tok = None

        if is_sent and ask_ofr_m:
            our_dir = 'bid'
            counter_override_y = float(ask_ofr_m.group(1))
            bid_str = (our_bid_m.group(1) or our_bid_m.group(2)) if our_bid_m else None
            yield_pct = float(bid_str) if bid_str else None
            price_notation = 'ABSOLUTE'
            raw_price_token = f"bid={yield_pct}/询ofr={counter_override_y}" if yield_pct is not None else f"询ofr={counter_override_y}"
            if seg_rec is not None:
                seg_rec.add_consumed(*ask_ofr_m.span(1), 'yield', counter_override_y, field='counter_yield_pct', side='counter')
                if our_bid_m:
                    g_idx = 1 if our_bid_m.group(1) else 2
                    seg_rec.add_consumed(*our_bid_m.span(g_idx), 'yield', yield_pct, field='yield_pct', side='our')
        elif is_sent and ask_bid_m:
            our_dir = 'ofr'
            counter_override_y = float(ask_bid_m.group(1))
            ofr_str = (our_ofr_m.group(1) or our_ofr_m.group(2)) if our_ofr_m else None
            yield_pct = float(ofr_str) if ofr_str else None
            price_notation = 'ABSOLUTE'
            raw_price_token = f"ofr={yield_pct}/询bid={counter_override_y}" if yield_pct is not None else f"询bid={counter_override_y}"
            if seg_rec is not None:
                seg_rec.add_consumed(*ask_bid_m.span(1), 'yield', counter_override_y, field='counter_yield_pct', side='counter')
                if our_ofr_m:
                    g_idx = 1 if our_ofr_m.group(1) else 2
                    seg_rec.add_consumed(*our_ofr_m.span(g_idx), 'yield', yield_pct, field='yield_pct', side='our')
        elif dual_broker_m and not is_sent:
            counter_override_y = float(dual_broker_m.group(1))
            yield_pct = float(dual_broker_m.group(2))
            our_dir = 'bid'
            if seg_rec is not None:
                seg_rec.add_consumed(*dual_broker_m.span(1), 'yield', counter_override_y, field='counter_yield_pct', side='counter')
                seg_rec.add_consumed(*dual_broker_m.span(2), 'yield', yield_pct, field='yield_pct', side='our')
            price_notation = 'ABSOLUTE'
            raw_price_token = dual_broker_m.group(0)
        elif you_side_m is not None:
            yield_pct = float(you_side_m.group(2))
            our_dir = 'bid' if you_side_m.group(1).lower() == 'bid' else 'ofr'
            speaker_side = 'ofr' if our_dir == 'bid' else 'bid'
            price_notation = 'ABSOLUTE'
            raw_price_token = you_side_m.group(0)
            if seg_rec is not None:
                seg_rec.add_consumed(*you_side_m.span(2), 'yield', yield_pct, field='yield_pct', side='our')
        elif val_bp_m:
            sign = 1.0 if val_bp_m.group(1) == '+' else -1.0
            bp_val = float(val_bp_m.group(2))
            raw_price_token = val_bp_m.group(0).strip()
            price_notation = 'VALUATION_BP'
            cnbd_base = (target_anc or {}).get('valuation_cnbd') or anchor_ref_y
            if cnbd_base is not None:
                raw_calc = Decimal(str(cnbd_base)) + Decimal(str(sign * bp_val)) / Decimal('100')
                # R8 第5条 & 业务口径：仅『估值±xbp』保留小数点两位四舍五入（如 2.2306 + 3bp -> 2.26），其余任何非估值±x报价均不做2位小数四舍五入
                yield_pct = round_half_up_2(raw_calc)
                adopted_yield_span = val_bp_m.span()
                adopted_yield_kind = 'valuation_bp'
                shorthands.append({
                    'raw_token': raw_price_token,
                    'resolved_value': yield_pct,
                    'unit': '%',
                    'kind': 'VALUATION_BP',
                    'anchor_yield_pct': cnbd_base,
                    'bond_code': (target_anc or {}).get('bond_code'),
                    'bond_name': (target_anc or {}).get('bond_name'),
                    'explanation': f"估值加减点 '{raw_price_token}' 基于锚点 {cnbd_base}% 折算为 {yield_pct}%",
                })
        elif decimal_yields:
            yield_pct = decimal_yields[0]
            adopted_yield_span = explicit_int_span or decimal_yield_spans[0]
            adopted_yield_kind = 'yield'
            price_notation = 'ABSOLUTE'
            raw_price_token = explicit_int_token or str(yield_pct)
        elif digit_tokens:
            reaffirmed = not availability and not referenced and not is_sent and _reaffirmed_rate(
                state, message, target_inq, digit_tokens, anchor_ref_y)
            for d_idx, dtok in enumerate(digit_tokens):
                if reaffirmed and d_idx == 0:
                    continue
                resolved = resolve_shorthand_yield(dtok, anchor_ref_y, max_bp_diff=shorthand_cap_bp)
                if resolved is None and anchor_ref_y is None and (new_code or new_name or explicit_ancs) and len(dtok) == 2:
                    cat_hint = classify_bond_category(new_name or (target_anc or {}).get('bond_name'), new_code or (target_anc or {}).get('bond_code'))
                    d_int = int(dtok)
                    synthetic_anchor = 1.65 if (cat_hint in ('CD', 'SCP') and d_int >= 35) else (1.90 if d_int >= 90 else 2.0 + d_int / 100.0)
                    resolved = resolve_shorthand_yield(dtok, synthetic_anchor, max_bp_diff=45.0)
                    if resolved is not None:
                        pending_unanchored_tok = dtok
                if resolved is not None:
                    yield_pct = resolved
                    adopted_yield_span = digit_token_spans[d_idx]
                    adopted_yield_kind = 'yield_shorthand'
                    price_notation = 'YIELD_SHORTHAND'
                    raw_price_token = dtok
                    shorthands.append({
                        'raw_token': dtok,
                        'resolved_value': resolved,
                        'unit': '%',
                        'kind': 'YIELD_SHORTHAND',
                        'anchor_yield_pct': anchor_ref_y,
                        'bond_code': (target_anc or {}).get('bond_code') or new_code,
                        'bond_name': (target_anc or {}).get('bond_name') or new_name,
                        'reference_anchor': bool(shorthand_cap_bp is None),
                        'explanation': (
                            (
                                f"引用消息中该券价格 {anchor_ref_y}% 为锚点（有引用不设基点上限），非规范性数字 '{dtok}' 取锚点整数 -1/0/+1 三档中最近一档 {resolved}%"
                                if shorthand_cap_bp is None
                                else f"非规范性数字 '{dtok}' 结合上下文锚点 {anchor_ref_y}% 识别为 {resolved}%"
                            )
                            if anchor_ref_y is not None
                            else f"首轮非规范性数字 '{dtok}' 按品种区间识别为 {resolved}%（后续盘口到达自动复核）"
                        ),
                    })
                    break
        elif pre_price_form_info is None:
            int_m = re.search(r'(?<![0-9.])([1-8])\s*(?:bid|ofr|%|是吧|[?？])', cur_s, re.I)
            if int_m:
                resolved_int = resolve_integer_yield(int_m.group(1), anchor_ref_y)
                if resolved_int is not None:
                    yield_pct = resolved_int
                    adopted_yield_span = int_m.span(1)
                    adopted_yield_kind = 'yield_shorthand'
                    price_notation = 'YIELD_SHORTHAND'
                    raw_price_token = int_m.group(1)
                    shorthands.append({
                        'raw_token': int_m.group(1),
                        'resolved_value': resolved_int,
                        'unit': '%',
                        'kind': 'INTEGER_YIELD',
                        'anchor_yield_pct': anchor_ref_y,
                        'bond_code': (target_anc or {}).get('bond_code') or new_code,
                        'bond_name': (target_anc or {}).get('bond_name') or new_name,
                        'explanation': f"整数简写 '{int_m.group(0).strip()}' 结合锚点识别为 {resolved_int}%",
                    })

        if net_price is not None and price_notation is None:
            price_notation = 'NET_PRICE'
            raw_price_token = pre_price_form_info['raw_token'] if pre_price_form_info else str(net_price)
        elif full_price is not None and price_notation is None:
            price_notation = 'FULL_PRICE'
            raw_price_token = pre_price_form_info['raw_token'] if pre_price_form_info else str(full_price)

        # S3（业务裁决，取代原 R31/B4 门控）：我方「可以 + 量」（如 R31「可以2000」）是我方自己报的量，写我方量。
        # 疑问（可以2000吗）与条件（不行就…）已在前置门闩剥离；这里只再拦否定/反问写法（不可以2000、可以2000么）。
        if (
            is_sent
            and target_inq is not None
            and yield_pct is None
            and volume_wan is not None
            and not referenced_target
            and re.fullmatch(r'\S*可以\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)?\S*', _strip_confirm_decor(ln), re.I)
            and CONFIRM_NEGATION_GUARD_RE.search(ln)
        ):
            if rep is not None:
                rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                if vol_span:
                    seg_rec.add_consumed(*vol_span, 'hold')
            if 'ACK' not in intents:
                intents.append('ACK')
            target_inquiry_ids.append(target_inq['inquiry_id'])
            attribution_records.append((attr_level, attr_reason))
            continue

        if seg_rec is not None:
            side_lbl = 'our' if is_sent else 'counter'
            if vol_span is not None and volume_wan is not None:
                seg_rec.add_consumed(vol_span[0], vol_span[1], 'volume', volume_wan, field='volume_wan' if is_sent else 'counter_volume_wan', side=side_lbl)
            if adopted_yield_span is not None and yield_pct is not None:
                seg_rec.add_consumed(adopted_yield_span[0], adopted_yield_span[1], adopted_yield_kind, yield_pct, field='yield_pct' if is_sent else 'counter_yield_pct', side=side_lbl)

        # S14(sent): 我方转发中介带尾部双边对峙播报（"Ofr好到1.75行权，你Bid1.82行权"）属转发行情，按 K1 不得误建询价
        if is_sent and dual_broker_m and sent_reference:
            if seg_rec is not None:
                seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            continue
        # 铁律：任何贴格式化行情报价的消息绝不可能是成交；且含市场成交价参考（如 "市场成交 2.30"、"1.84成交，你Ofr1.79"）绝非成交
        has_done_tail = (
            not has_formatted_quote
            and not line_had_conditional_stripped
            and not QUESTION_MARKER_RE.search(seg_text_base)
            and not MARKET_TRADE_REF_RE.search(ln)
            and bool(
                ORAL_DONE_RE.fullmatch(_strip_confirm_decor(ln))
                or re.search(
                    rf'(?:(?<![A-Za-z])done(?![A-Za-z])|(?<![市场最新昨日今日二级中介外围同业未没不])成交)(?:吧|了|哈|哦|呀)?(?:\s*{_REF_SIZE})?\s*[!！。.~～]*$',
                    ln,
                    re.I,
                )
            )
        )
        lot_take = is_sent and not line_had_conditional_stripped and _take_stated_lot(ln)
        has_take_confirm = (
            not line_had_conditional_stripped
            and (
                lot_take
                or (is_sent and bool(re.search(r'给我[吧了呀ba~～]*|给偶[吧了呀~～]*|要了|收了|给你[吧了呀~～]*|(?<![A-Za-z])(?:tkn|taken|gvn|given)(?![A-Za-z])', ln, re.I)))
                or (
                    is_sent
                    and yield_pct is None
                    and not decimal_yields
                    and not digit_tokens
                    and not CONFIRM_NEGATION_GUARD_RE.search(ln)
                    and bool(re.search(r'(?<![0-9.])(?:点吧|点了吧|点一下|那我点)', ln))
                )
                or (not is_sent and bool(re.search(r'(?<![A-Za-z])(?:tkn|taken|gvn|given)(?![A-Za-z])', ln, re.I)))
            )
        )

        is_standalone_trade_tuple = bool(
            not state.get('bond_anchors')
            and not state.get('inquiries')
            and '继续' not in ln
            and (yield_pct is not None or net_price is not None or full_price is not None)
            and (volume_wan is not None or settlement_raw is not None or explicit_int_exercise is not None)
        )
        standalone_reply_cand = _reply_targets_deal(state, line_message) if referenced else None
        if (
            attr_level == 'UNRESOLVED'
            and not (new_code or new_name)
            and (yield_pct is not None or decimal_yields or digit_tokens or len(explicit_ancs) > 1)
            and not is_standalone_trade_tuple
            and not (standalone_reply_cand is not None and not standalone_reply_cand.get('inquiry_id'))
        ):
            if rep is not None:
                if len(cand_refs_line) >= 2:
                    rep.mark_ambiguous(cand_refs_line)
                else:
                    rep.gate('NO_TARGET')
            attribution_records.append((attr_level, attr_reason))
            if 'CHAT' not in intents and not intents:
                intents.append('CHAT')
            continue

        deal_ex_flag = _deal_exercise_flag(ln)
        deal_cp_name = _extract_deal_counterparty(ln)
        has_inquiry_slot = any(
            x is not None
            for x in (
                new_code,
                new_name,
                yield_pct,
                counter_override_y,
                net_price,
                full_price,
                volume_wan,
                settlement_raw,
                account_raw,
                our_dir,
            )
        ) or bool(explicit_ancs) or has_done_tail or lot_take
        has_any_slot = (has_inquiry_slot or (deal_ex_flag and (target_anc or {}).get('last_quote_id'))
                        or ((deal_ex_flag or deal_cp_name) and _live_deals(state)))
        if not has_any_slot or re.search(r'^推荐$|看看这些|不免哦|发单待定|暂时还没给到|要不了这么多|你看看要多少', ln, re.I):
            if same_message_quote is not None and re.search(r'^推荐$', ln):
                if '推荐' not in (same_message_quote['fields'].get('tags') or []):
                    same_message_quote['fields'].setdefault('tags', []).append('推荐')
                if seg_rec is not None:
                    seg_rec.target_refs.append(same_message_quote['quote_id'])
                    seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                continue
            if 'CHAT' not in intents:
                intents.append('CHAT')
            if target_inq is not None:
                target_inquiry_ids.append(target_inq['inquiry_id'])
                attribution_records.append((attr_level, attr_reason))
            continue

        # “成交价出”是一笔明确卖报，方向取自发言方，不能由已有询价的相反方向倒推。
        sale = _AT_TRADE_OFFER.search(ln)
        if sale:
            our_dir, speaker_side = ('ofr' if is_sent else 'bid'), 'ofr'
            yield_pct = float(sale['price'])
            volume_wan = parse_single_volume(sale['amount'])
            if volume_wan is None or volume_wan <= 0 or not 0.3 <= yield_pct <= 15:
                gate_reasons.append('NO_TARGET')
                issues.append({'message_id': mid, 'code': 'INVALID_OFFER_TERMS'})
                continue

        # R5: 只让同句尾部的可执行报价更新行情。定向提议留给询价分支。
        if (
            not is_sent
            and same_message_quote is not None
            and same_message_anchor is not None
            and target_inq is None
            and not (new_code or new_name)
            and not dual_broker_m
            and not re.search(r'(?:你们?|您|我(?:们|方|这边)?)\s*(?:bid|ofr|offer)|给你|给我|(?<![A-Za-z])(?:tkn|taken|gvn|given)(?![A-Za-z])', ln, re.I)
            and not has_done_tail
        ):
            sq_id = same_message_quote['quote_id']
            # 原盘口和同句尾部更新是两个时点。仅在本次输出留下前值，下一轮只使用更新后的报价。
            qf = copy.deepcopy(same_message_quote['fields'])
            target_side = speaker_side or ('bid' if qf.get('quote_side') == 'bid' else 'ofr')
            if speaker_side and not sale:
                other = 'bid' if speaker_side == 'ofr' else 'ofr'
                qf['quote_side'] = speaker_side
                qf[other + '_yield_pct'] = qf[other + '_volume_wan'] = None
                qf[other + '_volume_parts_wan'] = []
                qf.pop(other + '_price_yuan', None)
                if qf.get('market_prices'):
                    qf['market_prices'].pop(other, None)
            if yield_pct is not None:
                # 明确报新价没有报量时不能沿用旧量。市场成交参考不构成新的挂单。
                if not _num_close(qf.get(target_side + '_yield_pct'), yield_pct) and volume_wan is None:
                    qf[target_side + '_volume_wan'] = None
                    qf[target_side + '_volume_parts_wan'] = []
                qf[target_side + '_yield_pct'] = yield_pct
                if 'market_prices' in qf:
                    qf['market_prices'][target_side] = {'kind': 'Y', 'value': yield_pct}
            if volume_wan is not None:
                qf[target_side + '_volume_wan'] = volume_wan
                qf[target_side + '_volume_parts_wan'] = [volume_wan]
            if sale:
                qf['quote_side'] = 'bilateral' if qf.get('bid_yield_pct') is not None else 'ofr'
            qf['yield_pct'] = qf.get(target_side + '_yield_pct')
            qf['volume_wan'] = qf.get(target_side + '_volume_wan')
            if qf.get('market_prices'):
                _put_market_prices(qf, qf['market_prices'])
            qf['has_trailing_phrase'] = True
            for q_list in (state['quotes'], quote_results, current_items):
                for q_item in reversed(q_list):
                    if q_item.get('quote_id') == sq_id and not q_item.get('deal_id') and not q_item.get('inquiry_id'):
                        if q_list is quote_results:
                            q_item.setdefault('book_before_tail', {
                                k: v for k, v in q_item['fields'].items() if v is not None and k in (
                                    'bid_yield_pct', 'ofr_yield_pct', 'bid_volume_wan', 'ofr_volume_wan',
                                    'market_prices', 'price_notation', 'bid_price_yuan', 'ofr_price_yuan',
                                )
                            })
                        q_item['fields'] = copy.deepcopy(qf)
                        break
            upd_bid_y, upd_ofr_y = qf.get('bid_yield_pct'), qf.get('ofr_yield_pct')
            _upsert_bond_anchor(
                state,
                bond_code=same_message_anchor.get('bond_code'),
                market=same_message_anchor.get('market'),
                bond_name=same_message_anchor.get('bond_name'),
                quote_side=qf.get('quote_side'),
                bid_yield_pct=upd_bid_y,
                ofr_yield_pct=upd_ofr_y,
                bid_volume_wan=qf.get('bid_volume_wan'),
                ofr_volume_wan=qf.get('ofr_volume_wan'),
                last_yield_pct=yield_pct if yield_pct is not None else (upd_ofr_y if upd_ofr_y is not None else upd_bid_y),
                quote_id=sq_id,
                message_id=mid,
            )
            if seg_rec is not None:
                seg_rec.target_refs.append(sq_id)
                seg_rec.speech_act = 'QUOTE_PROPOSE'
                seg_rec.written_fields.append('quote_supplement')
            continue

        # === 状态归约：区分「对手方新报单边行情」、「对既有询价改价/改量/对峙/补要素」与「新建询价」===
        if target_inq and not referenced and _ambiguous_name_in_message(message, target_inq):
            target_inq = None
        eff_code = new_code or (target_anc or {}).get('bond_code') or (target_inq['fields'].get('bond_code') if target_inq else None)
        eff_mkt = new_mkt or (target_anc or {}).get('market') or (target_inq['fields'].get('market') if target_inq else infer_market(eff_code or ''))
        eff_name = new_name or (target_anc or {}).get('bond_name') or (target_inq['fields'].get('bond_name') if target_inq else None)

        # 情况 A：对手方发来含明确券码/券名的单行新报价且当前无该券活跃询价（不含『给你/给我』定向意向）
        directed_intent = bool(re.search(r'给你|给我', ln))
        publish_sale = sale and (eff_code or eff_name)
        explicit_single = (
            speaker_side in ('bid', 'ofr') and not (dual_broker_m or you_side_m)
            and bool(re.search(r'(?<![a-z])(?:bid|ofr|offer)(?![a-z])|买入|卖出|(?<![发退需不想])(?:出|卖|收|买|要)(?=\s*\d|请示|$)', ln, re.I))
        )
        named_side_quote = (
            explicit_single and (new_code or new_name or explicit_ancs)
            and any(p is not None for p in (yield_pct, net_price, full_price)) and volume_wan and not _LOT_ACTION_RE.search(ln)
            and not (QUESTION_MARKER_RE.search(ln) or CONDITIONAL_RE.search(ln))
        )
        if (not is_sent and (publish_sale or ((new_code or new_name) and target_inq is None) or named_side_quote)
                and not has_done_tail and not directed_intent):
            q_side = speaker_side or 'ofr'
            q_single = {
                'bond_code': eff_code,
                'market': eff_mkt,
                'bond_name': eff_name,
                'tenor_raw': None,
                'exercise_flag': '行权' if '行权' in ln else ('到期' if '到期' in ln else None),
                'quote_side': q_side,
                'side_source': 'explicit' if explicit_single else 'default',
                'bid_yield_pct': yield_pct if q_side == 'bid' else None,
                'ofr_yield_pct': yield_pct if q_side != 'bid' else None,
                'bid_volume_wan': volume_wan if q_side == 'bid' else None,
                'ofr_volume_wan': volume_wan if q_side != 'bid' else None,
                'bid_volume_parts_wan': (size_parts or [volume_wan]) if (q_side == 'bid' and volume_wan) else [],
                'ofr_volume_parts_wan': (size_parts or [volume_wan]) if (q_side != 'bid' and volume_wan) else [],
                'yield_pct': yield_pct,
                'volume_wan': volume_wan,
                'net_price': net_price,
                'full_price': full_price,
                'valuation_cnbd': None,
                'valuation_csi': None,
                'coupon_pct': None,
                'rating_raw': None,
                'settlement_raw': settlement_raw,
                'broker_raw': None,
                'price_notation': price_notation or 'ABSOLUTE',
                'raw_price_token': raw_price_token,
                'anchor_yield_pct': yield_pct,
                'tags': [],
                'evidence_text': ln,
            }
            if publish_sale:
                q_single['side_source'] = 'explicit'
                q_single['market_prices'] = {'ofr': {'kind': 'Y', 'value': yield_pct}}
            elif yield_pct is None and (net_price is not None or full_price is not None):
                leg = {'kind': 'N', 'value': net_price} if net_price is not None else {'kind': 'F', 'value': full_price}
                _put_market_prices(q_single, {q_side: leg})
            q_ent = _ingest_market_quote(state, q_single, line_message, quote_results, amendment_results, current_items,
                                         intents, target_inquiry_ids=target_inquiry_ids)
            target_quote_ids.append(q_ent['quote_id'])
            if seg_rec is not None:
                seg_rec.target_refs.append(q_ent['quote_id'])
                seg_rec.speech_act = 'QUOTE_PROPOSE'
                seg_rec.written_fields.append('quote')
            attribution_records.append(('NEW_ENTITY', f"新增对手方单券行情 {eff_code or ''} {eff_name or ''}".strip()))
            continue

        prices = (yield_pct, net_price, full_price)
        if (not referenced and is_sent and not volume_wan
                and _market_observation(state, message, target_inq, our_dir, yield_pct)):
            iid = target_inq['inquiry_id']
            state['sources'][mid]['observed_market'] = {'inquiry_id': iid, 'side': our_dir, 'yield_pct': yield_pct}
            _set_focus(state, iid)
            target_inquiry_ids.append(iid)
            _link_message_entity(state, mid, iid)
            intents.append('CHAT')
            gate_reasons.append('HOLD_CHAT')
            attribution_records.append((attr_level, '本方转述对侧行情，不改变询价方向或议价'))
            continue
        lot_key = _bond_key(eff_code, eff_name)
        explicit_lot = bool(
            is_sent and lot_key in (lot_bonds or ()) and (new_code or new_name or explicit_ancs)
            and our_dir and volume_wan and any(p is not None for p in prices) and not _LOT_ACTION_RE.search(ln)
        )
        if target_anc and explicit_lot and target_anc.get('book_source') == 'received':
            # 锚点只记最后一档。逐笔在最近一次同券报价中选对侧同价档，避免把末档复制给整批。
            last = next((q for q in reversed(state['quotes']) if q['quote_id'] == target_anc.get('last_quote_id')), None)
            if last:
                opposite = 'ofr' if our_dir == 'bid' else 'bid'
                matched = [
                    q for q in state['quotes']
                    if q.get('source_message_id') == last.get('source_message_id')
                    and q.get('status') == 'active' and _matches_anchor(q, target_anc)
                    and _num_close(q['fields'].get(opposite + '_yield_pct'), yield_pct)
                    and q['quote_id'] not in target_quote_ids
                ]
                exact = [q for q in matched if _num_close(q['fields'].get(opposite + '_volume_wan'), volume_wan)]
                matched = exact or matched
                if len(matched) == 1:
                    target_anc = _lot_anchor(target_anc, matched[0])
                else:
                    target_anc = {**target_anc, 'last_quote_id': None, 'book_source': None}

        identify_lot = explicit_lot or (target_inq and (
            new_code or new_name or explicit_ancs or refs or any(p is not None for p in prices)
        ))
        if identify_lot and not (target_inq and _is_focus_closed(state, target_inq)):
            same_bond = [i for i in state['inquiries'] if _inquiry_matches_bond(i, eff_code, eff_name, eff_mkt)]
            candidates = [i for i in same_bond if not _is_focus_closed(state, i)]
            # 同券独立报另一侧不继承先前询价的量和议价，原单即使已达成但未收到回执也保留。
            named_offer = (
                is_sent and explicit_single and (new_code or new_name or explicit_ancs)
                and our_dir in ('bid', 'ofr') and any(p is not None for p in prices)
                and not (refs or referenced or has_take_confirm or has_done_tail or _LOT_ACTION_RE.search(ln)
                         or re.search(r'改|调|换|更正|报错|写错', ln))
            )
            other_side = [
                i for i in candidates if i.get('our_participated')
                and i['fields'].get('our_direction') in ('bid', 'ofr')
                and i['fields'].get('our_direction') != our_dir
                and i['fields'].get('our_direction_source') != 'default_bid'
            ] if named_offer else []
            if explicit_lot:
                candidates = [i for i in candidates if i.get('updated_message_id') != mid and _num_close(i['fields'].get('volume_wan'), volume_wan)]
                target_inq = _inquiry_lot(candidates, refs, our_dir, prices, volume_wan)
            elif other_side and len(other_side) == len(candidates):
                target_inq = None
                target_anc = None
                attr_level, attr_reason = 'NEW_ENTITY', '本方同券另报反向价格，独立询价'
            elif other_side and len(other_side) + 1 == len(candidates) and not (lot_bonds or refs):
                target_inq = next(i for i in candidates if i not in other_side)
            elif len(candidates) > 1 or any(
                i is not target_inq and i.get('created_message_id') == target_inq.get('created_message_id')
                for i in same_bond
            ):
                target_inq = _inquiry_lot(candidates, refs, our_dir, prices, volume_wan, counter=not is_sent)
                if target_inq is None:
                    issues.append({'message_id': mid, 'code': 'AMBIGUOUS_INQUIRY_TARGET'})
                    gate_reasons.append('NO_TARGET')
                    attribution_records.append(('UNRESOLVED', '同券多档未能唯一确定修改目标'))
                    continue

        partial_take = is_sent and not line_had_conditional_stripped and bool(re.search(r'点\s*\d|点吧|给我|要\s*\d', ln))
        selected_lot = None
        if (not line_had_conditional_stripped and (
                has_done_tail or is_sent and (has_take_confirm or partial_take or re.search(r'(?:要|拿|收|买|卖|给你)\s*\d', ln)))):
            lot_dir = our_dir or ((target_inq or {}).get('fields') or {}).get('our_direction')
            if has_done_tail or _LOT_POSITION.search(ln):
                lot_dir, conflict = _confirmation_direction(
                    state, line_message, target_anc, target_inq, ln, our_dir, prices,
                )
                if conflict:
                    issues.append({'message_id': mid, 'code': conflict})
                    gate_reasons.append(conflict)
                    state['sources'][mid]['invalid_terms'] = True
                    intents.append('CHAT')
                    continue
                our_dir = lot_dir
            lot_side = 'bid' if lot_dir == 'ofr' else 'ofr'
            selected_lot = _select_volume_lot(state, target_anc, target_inq, lot_side, ln)
            if selected_lot is not None:
                if (not selected_lot or not target_anc or (volume_wan or 0) > selected_lot['volume_wan']
                        or any(p is not None and not _num_close(p, selected_lot['price']) for p in prices)
                        or CONFIRM_NEGATION_GUARD_RE.search(ln) or QUESTION_MARKER_RE.search(raw_ln)):
                    issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
                    gate_reasons.append('DEAL_VOLUME_CONFLICT')
                    state['sources'][mid]['invalid_terms'] = True
                    intents.append('CHAT')
                    continue
                price_form_detected = selected_lot['price_form']
                yield_pct, net_price, full_price = prices = tuple(
                    selected_lot['price'] if form == price_form_detected else None for form in ('收益率', '净价', '全价'))
                target_anc = {**target_anc, lot_side + '_volume_wan': selected_lot['volume_wan'],
                              'net_price': net_price, 'full_price': full_price,
                              'exercise_flag': selected_lot.get('exercise_flag')}
                volume_wan = volume_wan or selected_lot['volume_wan']
                has_take_confirm, partial_take = True, False
        if volume_wan is not None or has_done_tail or has_take_confirm or partial_take or re.search(r'(?<![a-z])done|我点|给我|给你', ln, re.I):
            book_limit = selected_lot['volume_wan'] if selected_lot else None
            if is_sent and not target_inq and target_anc and target_anc.get('book_source') == 'received':
                book_limit = target_anc.get('bid_volume_wan' if our_dir == 'ofr' else 'ofr_volume_wan')
            if reject_confirmation(
                target_inq, volume_wan, size_evidence,
                unqualified=(has_take_confirm or has_done_tail or partial_take) and not (
                    new_code or new_name or explicit_ancs or any(p is not None for p in prices)
                ),
                partial=not has_done_tail and not (has_take_confirm and not partial_take), book_limit=book_limit,
                unpriced_done=has_done_tail and all(p is None for p in prices),
            ):
                continue
            if partial_take and not has_done_tail and volume_wan is not None:
                limit = target_inq['fields'].get('counter_volume_wan') if target_inq else book_limit
                if limit is not None and volume_wan > limit:
                    # 超量的本方需求仍可继续议价，不承接价格，也不触发拍板。
                    has_take_confirm = False
                    partial_take = False
                    if target_inq is not None and not _is_focus_closed(state, target_inq):
                        target_inq['status'] = 'negotiating'

        # 仅本方户名，未找到唯一可补的询价。保留本轮事实，不借历史行情另开单或向多笔成交分配。
        account_only = (account_raw and volume_wan is None and not any(p is not None for p in prices)
                        and not (our_dir or settlement_raw or has_done_tail or has_take_confirm))
        if account_only and not target_inquiry_ids:
            if not (new_code or new_name or explicit_ancs or referenced):
                active = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
                last = state.get('seen_message_ids') or []
                tickets = [d for d in _live_deals(state) if len(last) >= 2 and d.get('source_message_id') == last[-2]]
                # 单笔正式回执紧接的补户名可明确归属。多笔在谈时禁止仅按时间先后选一笔。
                if len(tickets) == 1 and tickets[0].get('confirmation_stage') == 'broker_ticket':
                    target_inq = _inquiry_by_id(state, tickets[0].get('inquiry_id'))
                elif len(active) == 1:
                    target_inq = active[0]
                    attr_level, attr_reason = 'L3_UNIQUE_ACTIVE', '单独补户名归属唯一未结询价'
                elif len(active) > 1 or len(tickets) > 1:
                    # 同一轮多张回执可能各有唯一父询价，最后一张并不代表整批。
                    target_inq = None
            # 一张父询价有多笔成交时，指定父询价或券名也不能授权对每张成交单补同一个户名。
            if target_inq and _inquiry_has_deal(state, target_inq) and _deal_for_inquiry(state, target_inq) is None:
                target_inq = None
        if account_only and target_inq is None and not target_inquiry_ids:
            allocation = _parse_account_allocation(ln, _live_deals(state))
            hold_account(account_raw, 'remainder' if allocation and allocation.get('remainder_account') else 'single')
            if seg_rec is not None:
                seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            continue

        # DIR-P0-3：群聊中两段不同外部发言人的 received 消息（无我方参与且未点名本方机构），禁止撮合为我方成交或合并入第三方询价
        if _is_group_third_party_cross_match(state, line_message, target_inq, target_anc, raw_ln, identity_profile):
            gate_reasons.append('GROUP_THIRD_PARTY')
            if rep is not None:
                rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            attribution_records.append(('NONE', '群聊外部第三方之间交互且无本方参与，不撮合为本方询价或成交'))
            continue

        # 询价退出焦点后，旧行情仍可定位到同一只券。双方的裸量、同价量或补清算
        # 都先核对已成交对象，不能仅凭行情锚点新建询价。明确的独立报量仍按 S3 处理。
        independent = bool((_INDEPENDENT_OFFER.search(raw_ln) or _NEW_TRADE_RE.search(raw_ln))
                           and (volume_wan is not None or yield_pct is not None
                                or net_price is not None or full_price is not None)
                           and not (has_take_confirm or has_done_tail or _amends_deal_volume(raw_ln)
                                    or CONDITIONAL_RE.search(raw_ln) or _REFUSED_TERMS_RE.search(raw_ln)))
        new_inquiry_speech = bool(independent or tranche or _NEW_INQUIRY_VOLUME_RE.search(ln))
        # 无父询价的独立中介单允许引用、前置声明或明确修改量、清算和行权。券价方向与机构固定。
        if (
            target_inq is None
            and not new_inquiry_speech
            and not has_take_confirm
            and not has_done_tail
            and same_message_quote is None
        ):
            standalone_reply_deal = standalone_reply_cand if (standalone_reply_cand is not None and not standalone_reply_cand.get('inquiry_id')) else None
            standalone_hit = None
            if standalone_reply_deal is not None:
                standalone_hit = standalone_reply_deal
            elif not referenced:
                cand_unique = _unique_amend_deal(state, line_message)
                if cand_unique is not None and not cand_unique.get('inquiry_id'):
                    standalone_hit = cand_unique
                elif eff_code or eff_name:
                    stated_b = {'bond_code': eff_code, 'bond_name': eff_name, 'market': eff_mkt}
                    same_bond_deals = [
                        d for d in _implicit_amend_candidates(state, line_message, raw_ln)
                        if _deal_bond_same(d['fields'], stated_b)
                    ]
                    if len(same_bond_deals) == 1 and not same_bond_deals[0].get('inquiry_id'):
                        standalone_hit = same_bond_deals[0]
            if standalone_hit is not None:
                st_fields = standalone_hit.get('fields') or {}
                st_ex_flag = deal_ex_flag
                st_cp_name = deal_cp_name
                st_amendable = bool(volume_wan is not None or settlement_raw or st_ex_flag or st_cp_name)
                st_explicit_amend_speech = bool(
                    _amends_deal_volume(raw_ln)
                    or (_LOCKED_DEAL_FIELD_AMEND_RE.search(ln) and not _AMEND_REFUSAL.search(ln))
                    or (
                        bool(settlement_raw or st_ex_flag or st_cp_name)
                        and re.search(r'(?:改为|改成|改一下|改下|改|更正|调整|换成|换为)', ln)
                        and not _AMEND_REFUSAL.search(ln)
                    )
                )
                st_authorized = bool(
                    st_explicit_amend_speech
                    or standalone_reply_deal is standalone_hit
                    or state.get('pending_deal_amend_id') == standalone_hit.get('deal_id')
                )
                if st_authorized and not _NON_DEAL_CHANGE.search(raw_ln):
                    stated_code_st = BOND_CODE_FULL_RE.search(pre_alias_text)
                    if stated_code_st and st_fields.get('market') and stated_code_st[2].upper() != st_fields['market']:
                        issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
                        gate_reasons.append('DEAL_LOCKED')
                        continue
                    st_bond_same = _stated_bond_matches_deal(st_fields, new_code, new_name)
                    st_price_same = _stated_price_matches_deal(st_fields, yield_pct, net_price, full_price)
                    st_dir_same = our_dir is None or our_dir == st_fields.get('our_direction')
                    if st_bond_same and st_price_same and st_dir_same and st_amendable:
                        if volume_wan is not None and (
                            not _valid_trade_size(volume_wan) or re.search(r'(?<![\d.])-\s*\d+', ln)
                        ):
                            issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
                            gate_reasons.append('DEAL_LOCKED')
                            continue
                        st_lvl = 'L2_REPLY_REFERENCE' if standalone_reply_deal is standalone_hit else attr_level
                        amended = _apply_deal_amendment(
                            state,
                            standalone_hit,
                            line_message,
                            amendment_results,
                            volume_wan=volume_wan,
                            volume_parts_wan=size_parts,
                            settlement_raw=settlement_raw,
                            exercise_flag=st_ex_flag,
                            counterparty_name=st_cp_name,
                            attribution_level=st_lvl,
                        )
                        if amended:
                            current_items.append(copy.deepcopy(standalone_hit))
                            if deal_results is not None:
                                deal_results.append(copy.deepcopy(standalone_hit))
                            _link_message_entity(state, mid, standalone_hit['deal_id'])
                            if seg_rec is not None:
                                seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                                seg_rec.target_refs.append(standalone_hit['deal_id'])
                                seg_rec.written_fields.extend([
                                    k for k in ('volume_wan', 'settlement_raw', 'counterparty_name', 'exercise_flag')
                                    if (standalone_hit.get('fields') or {}).get(k) is not None
                                ])
                            if 'DEAL_AMEND' not in intents:
                                intents.append('DEAL_AMEND')
                            attribution_records.append((
                                st_lvl,
                                f"独立成交单同券同价同方向改成交 {standalone_hit['deal_id']}，不改债券、价格和交易方向",
                            ))
                            continue
                    else:
                        gate_reasons.append('DEAL_LOCKED')
                        if rep is not None:
                            rep.gate('DEAL_LOCKED')
                        if 'CHAT' not in intents:
                            intents.append('CHAT')
                        attribution_records.append((
                            'DEAL_LOCKED',
                            f"独立成交单 {standalone_hit['deal_id']} 的债券、价格、交易方向不可修改",
                        ))
                        continue
        if (target_inq is None and (eff_code or eff_name) and not new_inquiry_speech
                and not has_take_confirm and not has_done_tail and same_message_quote is None):
            stated = {'bond_code': eff_code, 'bond_name': eff_name, 'market': eff_mkt}
            prior = next((d for d in reversed(_live_deals(state))
                          if _deal_on_message_day(state, d, message) and _deal_bond_same(d['fields'], stated)), None)
            affirmative_size = (
                is_sent and volume_wan is not None and re.search(r'可以\s*\d|\d\s*可以', ln)
                and not CONFIRM_NEGATION_GUARD_RE.search(ln)
            )
            if (prior and not affirmative_size
                    and (not our_dir or our_dir == prior['fields'].get('our_direction'))
                    and _stated_price_matches_deal(prior['fields'], *prices)):
                gate_reasons.append('DEAL_LOCKED')
                if rep is not None:
                    rep.gate('DEAL_LOCKED', speech_act='HOLD_CHAT')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                attribution_records.append(('DEAL_LOCKED', '同券成交后的补充信息没有独立新询价依据'))
                continue

        # 情况 B：同一条消息内显式重复点名同一券的多档/分笔独立询价（如 G357 5档阶梯bid）。
        # 已成交后的量要先分流：继续出/继续要/来拿是新询价的量；只有改量用语才改原成交的量。
        # 原成交的债券、价格、交易方向在两条路上都不改。
        same_msg_multi_leg = bool(
            target_inq is not None
            and target_inq.get('created_message_id') == mid
            and not refs and not _LOT_ACTION_RE.search(ln)
            and (new_code or new_name or explicit_ancs)
            and (yield_pct is not None or volume_wan is not None or net_price is not None or full_price is not None)
            and (
                (is_sent and (target_inq['fields'].get('yield_pct') is not None or target_inq['fields'].get('volume_wan') is not None))
                or (not is_sent and (target_inq['fields'].get('counter_yield_pct') is not None or target_inq['fields'].get('counter_volume_wan') is not None))
            )
        )
        locked_target = bool(
            target_inq is not None
            and (
                target_inq.get('deal_locked')
                or target_inq.get('status') == 'filled'
                or _inquiry_has_deal(state, target_inq)
            )
        )
        reply_deal = _reply_targets_deal(state, message) if locked_target and referenced else None
        deal_hit = None
        if locked_target:
            if reply_deal and reply_deal.get('inquiry_id') == target_inq['inquiry_id']:
                deal_hit = reply_deal
            elif not referenced:
                deal_hit = _deal_for_inquiry(state, target_inq)
        deal_fields = (deal_hit or {}).get('fields') or ((target_inq or {}).get('fields') or {})
        stated_code = BOND_CODE_FULL_RE.search(pre_alias_text)
        if (locked_target and stated_code and deal_fields.get('market')
                and stated_code[2].upper() != deal_fields['market']
                and (referenced or _amends_deal_volume(raw_ln))):
            issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
            gate_reasons.append('DEAL_LOCKED')
            continue
        bond_same = _stated_bond_matches_deal(deal_fields, new_code, new_name) if locked_target else True
        price_same = (
            _stated_price_matches_deal(deal_fields, yield_pct, net_price, full_price) if locked_target else True
        )
        stated_dir = our_dir if locked_target else None
        deal_dir = (deal_fields.get('our_direction') or None) if locked_target else None
        direction_same = (not locked_target) or stated_dir is None or stated_dir == deal_dir
        amend_volume_speech = _amends_deal_volume(raw_ln) and not new_inquiry_speech
        if locked_target and amend_volume_speech and deal_hit is None:
            issues.append({'message_id': mid, 'code': 'AMBIGUOUS_DEAL_TARGET'})
            gate_reasons.append('DEAL_LOCKED')
            if rep is not None:
                rep.gate('DEAL_LOCKED')
            continue
        identity_same = bool(bond_same and price_same and direction_same)
        # 我方在已成交券上发一句完整的新报价：本句点名券码/券名 + 显式方向词 + 价格，且价格或方向与原成交不同。
        # 这是重新发起询价（「<券> <价> bid/ofr」就是询价），不是裸价格补丁：新价记在新询价编号上，
        # 原成交的债券、价格、方向、量都不动。有改口用语、引用这笔成交、或已声明要改成交时不走这里。
        explicit_new_quote_after_lock = bool(
            locked_target
            and is_sent
            and bond_same
            and not identity_same
            and (new_code or new_name or explicit_ancs)
            and (yield_pct is not None or net_price is not None or full_price is not None)
            and _EXPLICIT_QUOTE_DIR_RE.search(ln)
            and not amend_volume_speech
            and not _DEAL_AMEND_ARM_RE.search(ln)
            and not (
                deal_hit is not None
                and (
                    reply_deal is deal_hit
                    or state.get('pending_deal_amend_id') == deal_hit.get('deal_id')
                )
            )
        )
        # 开新量：继续出/继续要等动作；或券/价/方向已经不同，且这句话带了量；或我方完整新报价。裸「95」不是新成交。
        new_order_after_lock = bool(
            locked_target
            and (
                new_inquiry_speech
                or (not bond_same)
                or (
                    not identity_same
                    and volume_wan is not None
                )
                or explicit_new_quote_after_lock
            )
        )
        # 本方以成交价报卖不是先前买单的改价，不能把原卖盘议价翻成买盘。
        sell_as_new = sale and is_sent and target_inq and target_inq['fields'].get('our_direction') == 'bid'
        force_reopen = bool(independent or same_msg_multi_leg or new_order_after_lock or sell_as_new)

        if locked_target and not force_reopen:
            exercise_flag = _deal_exercise_flag(ln)
            cp_name = _extract_deal_counterparty(ln)
            amendable = bool(volume_wan is not None or settlement_raw or exercise_flag or cp_name)
            # 只补本方户名时写询价户名，不改成交量价（如 R170「西藏111」）。
            if (
                bond_same
                and price_same
                and is_sent
                and account_raw
                and not amendable
                and yield_pct is None
                and net_price is None
                and full_price is None
            ):
                before_acc = copy.deepcopy(target_inq['fields'])
                target_inq['fields']['our_account_raw'] = account_raw
                target_inq['version'] += 1
                target_inq['updated_message_id'] = mid
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=target_inq,
                    before_fields=before_acc,
                    after_fields=target_inq['fields'],
                    attribution_level=attr_level,
                    raw_tokens={'our_account_raw': (account_raw, None)},
                    message_id=mid,
                )
                current_items.append(copy.deepcopy(target_inq))
                target_inquiry_ids.append(target_inq['inquiry_id'])
                _link_message_entity(state, mid, target_inq['inquiry_id'])
                if seg_rec is not None:
                    seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                    seg_rec.target_refs.append(target_inq['inquiry_id'])
                    seg_rec.written_fields.append('our_account_raw')
                if 'SUPPLEMENT' not in intents:
                    intents.append('SUPPLEMENT')
                attribution_records.append((attr_level, attr_reason))
                continue
            amend_authorized = bool(
                amend_volume_speech
                or (
                    deal_hit is not None
                    and (
                        reply_deal is deal_hit
                        or state.get('pending_deal_amend_id') == deal_hit.get('deal_id')
                    )
                )
            )
            if (identity_same and deal_hit is not None and amendable and amend_authorized
                    and not new_inquiry_speech and not _NON_DEAL_CHANGE.search(raw_ln)):
                if volume_wan is not None and (
                    not _valid_trade_size(volume_wan) or re.search(r'(?<![\d.])-\s*\d+', ln)
                ):
                    issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
                    gate_reasons.append('DEAL_LOCKED')
                    continue
                amended = _apply_deal_amendment(
                    state,
                    deal_hit,
                    message,
                    amendment_results,
                    volume_wan=volume_wan,
                    volume_parts_wan=size_parts,
                    settlement_raw=settlement_raw,
                    exercise_flag=exercise_flag,
                    counterparty_name=cp_name,
                    attribution_level=attr_level,
                )
                if amended:
                    current_items.append(copy.deepcopy(deal_hit))
                    if deal_results is not None:
                        deal_results.append(copy.deepcopy(deal_hit))
                    _link_message_entity(state, mid, deal_hit['deal_id'])
                    if seg_rec is not None:
                        seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                        seg_rec.target_refs.append(deal_hit['deal_id'])
                        seg_rec.written_fields.extend([
                            k for k in ('volume_wan', 'settlement_raw', 'counterparty_name', 'exercise_flag')
                            if (deal_hit.get('fields') or {}).get(k) is not None
                        ])
                    if 'DEAL_AMEND' not in intents:
                        intents.append('DEAL_AMEND')
                    attribution_records.append((
                        attr_level,
                        f"同券同价同方向改成交 {deal_hit['deal_id']}，不改债券、价格和交易方向",
                    ))
                    continue
            if yield_pct is not None or net_price is not None or full_price is not None or volume_wan is not None or settlement_raw or account_raw:
                gate_reasons.append('DEAL_LOCKED')
                if rep is not None:
                    rep.gate('DEAL_LOCKED')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                attribution_records.append((
                    'DEAL_LOCKED',
                    f"目标询价 {target_inq['inquiry_id']} 已成交。价格或债券不同，不能修改成交，也不能回写询价量价",
                ))
                continue
            if 'CHAT' not in intents:
                intents.append('CHAT')
            continue

        if target_inq is not None and not force_reopen:
            # 我方带成交用语（量可以给你 / 2.71 给你 …）隐含的方向与我方已明确方向矛盾：不拍板、不翻转、不写槽，记 OUR_DIRECTION_CONFLICT
            if is_sent and has_take_confirm:
                tf0 = target_inq.get('fields') or {}
                take_implied = _our_deal_word_direction(ln)
                take_dir_explicit = bool(
                    tf0.get('our_direction') in ('bid', 'ofr')
                    and tf0.get('our_direction_source') != 'default_bid'
                    and (target_inq.get('created_by_our') or tf0.get('yield_pct') is not None or tf0.get('volume_wan') is not None)
                )
                if take_implied and take_dir_explicit and tf0.get('our_direction') != take_implied:
                    _flag_our_direction_conflict(
                        issues, gate_reasons, intents, target_inquiry_ids, attribution_records, rep,
                        mid=mid, inq=target_inq, our_direction=tf0.get('our_direction'), implied=take_implied, ln=ln, lvl=attr_level, state=state,
                    )
                    continue
            # 更新既有活跃询价（R6 铁律1/2/3：发言方单侧写槽隔离）
            before_f = copy.deepcopy(target_inq['fields'])
            f = target_inq['fields']
            if selected_lot:
                target_inq['selected_quote_lot'] = selected_lot['selection']
                f['counter_volume_wan'] = selected_lot['volume_wan']
                f['exercise_flag'] = selected_lot.get('exercise_flag')
                f.update(counter_yield_pct=yield_pct, counter_net_price=net_price, counter_full_price=full_price,
                         counter_price_form=price_form_detected)
            if volume_wan is not None:
                if (_RELAYED_SIZE.match(ln.strip())
                        or re.search(r'(?:只(?:要|收|买|出|给|拿)|仅(?:要|收|买|出|给|拿)|最多|上限)\s*\d', ln)):
                    target_inq['limited_size_offer'] = 'our' if is_sent else 'counter'
                else:
                    target_inq.pop('limited_size_offer', None)
            if (f.get('our_direction_source') == 'default_bid' and not f.get('filled_volume_wan')
                    and not (CONDITIONAL_RE.search(ln) or ACK_CTX_NEGATION_RE.search(ln))):
                supported = our_dir or (_our_deal_word_direction(ln) if is_sent and has_take_confirm else None)
                if supported in ('bid', 'ofr'):
                    f['our_direction'] = supported
                    f.pop('our_direction_source', None)
            if eff_code and not f.get('bond_code'):
                f['bond_code'] = eff_code
                f['market'] = eff_mkt
            if eff_name and not f.get('bond_name'):
                f['bond_name'] = eff_name
            if '行权' in ln and not f.get('exercise_flag'):
                f['exercise_flag'] = '行权'
            elif '到期' in ln and not f.get('exercise_flag'):
                f['exercise_flag'] = '到期'

            is_partial_confirm = False
            raw_tok_map: dict[str, tuple[str | None, str | None]] = {}
            stated_price = any(p is not None for p in prices)
            if (volume_wan is not None and stated_price and not (dual_broker_m or you_side_m)
                    and not (_is_trial_price(ln) or QUESTION_MARKER_RE.search(ln) or CONDITIONAL_RE.search(ln))):
                state['sources'][mid].setdefault('priced_size_ids', []).append(target_inq['inquiry_id'])
            cash_offer = net_price is not None or full_price is not None or any(
                f.get(k) is not None for k in ('net_price', 'full_price', 'counter_net_price', 'counter_full_price')
            )
            if cash_offer and stated_price and not (dual_broker_m or you_side_m):
                # 本轮给了新价格，按本轮价型整体替换该侧旧提议。只补量时保留原价。
                prefix = '' if is_sent else 'counter_'
                for key, value in zip(_OFFER_PRICE_KEYS, prices):
                    if value is None and f.get(prefix + key) is not None:
                        f[prefix + key] = None
                if not is_sent and yield_pct is None:
                    target_inq['firm_counter_yield_pct'] = None
            elif cash_offer and not stated_price and (partial_take or has_take_confirm or has_done_tail):
                _align_accepted_price(f, from_counter=is_sent)
            if is_sent:
                if our_dir:
                    f['our_direction'] = our_dir
                    f.pop('our_direction_source', None)
                if counter_override_y is not None:
                    f['counter_yield_pct'] = counter_override_y
                    raw_tok_map['counter_yield_pct'] = (str(counter_override_y), 'ABSOLUTE')
                if partial_take:
                    is_partial_confirm = True
                    if not cash_offer and yield_pct is None and f.get('counter_yield_pct') is not None:
                        f['yield_pct'] = f['counter_yield_pct']
                    elif not stated_price and not referenced and not issues and not gate_reasons:
                        accepted = _take_size_from_mention(state, line_message, target_anc, target_inq, raw_ln, volume_wan)
                        if accepted is not None:
                            f.update(our_direction='bid', our_direction_source='action', yield_pct=accepted,
                                     our_price_form='收益率', price_notation='ABSOLUTE',
                                     price_reference_message_id=target_anc['mention_source'])
                if yield_pct is not None:
                    f.pop('price_reference_message_id', None)
                    f['yield_pct'] = yield_pct
                    f['our_price_form'] = '收益率'
                    f['price_notation'] = price_notation or f.get('price_notation') or 'ABSOLUTE'
                    f['raw_price_token'] = raw_price_token
                    raw_tok_map['yield_pct'] = (raw_price_token, price_notation)
                if net_price is not None:
                    f.pop('price_reference_message_id', None)
                    f['net_price'] = net_price
                    f['our_price_form'] = '净价'
                    if yield_pct is None:
                        f['price_notation'] = 'NET_PRICE'
                        f['raw_price_token'] = raw_price_token
                    raw_tok_map['net_price'] = (raw_price_token, 'NET_PRICE')
                if full_price is not None:
                    f.pop('price_reference_message_id', None)
                    f['full_price'] = full_price
                    f['our_price_form'] = '全价'
                    if yield_pct is None:
                        f['price_notation'] = 'FULL_PRICE'
                        f['raw_price_token'] = raw_price_token
                if volume_wan is not None:
                    f['volume_wan'] = volume_wan
                    f.pop('invalid_volume', None)
                    _set_size_parts(f, size_parts)
                    f['remaining_volume_wan'] = max(0.0, volume_wan - (f.get('filled_volume_wan') or 0.0))
                    target_inq['last_vol_proposer'] = 'our'
                    raw_tok_map['volume_wan'] = (raw_vol_token, None)
                if settlement_raw:
                    f['settlement_raw'] = settlement_raw
                    enrich_delivery_date_fields(f, message.get('message_time'))
                    raw_tok_map['settlement_raw'] = (settlement_raw, None)
                if account_raw:
                    f['our_account_raw'] = account_raw
                    raw_tok_map['our_account_raw'] = (account_raw, None)
                if yield_pct is not None or volume_wan is not None or net_price is not None or full_price is not None:
                    target_inq['last_proposer'] = 'our'
                    target_inq.pop('has_pending_ask', None)
                target_inq['our_participated'] = True
                if line_has_pending_ask or AVAILABILITY_ASK_RE.search(seg_text_base):
                    target_inq['has_pending_ask'] = True
            else:
                # R6 铁律 1/2/3：对手方发言严格只写 counter_*（唯独 dual_broker_m "Ofr好到X，你Bid Y" 按代词分槽）
                if dual_broker_m:
                    if counter_override_y is not None:
                        f['counter_yield_pct'] = counter_override_y
                        target_inq['firm_counter_yield_pct'] = counter_override_y
                        raw_tok_map['counter_yield_pct'] = (str(counter_override_y), 'ABSOLUTE')
                    if yield_pct is not None:
                        f['yield_pct'] = yield_pct
                    target_inq['last_proposer'] = 'counter'
                    target_inq.pop('has_pending_ask', None)
                elif you_side_m is not None:
                    # S4：「你Bid X」只写我方价，对手价量由同消息盘口按 K3 写入（不在这里动）。方向与在谈询价矛盾时不写。
                    if f.get('our_direction') in (None, our_dir):
                        if f.get('our_direction') is None:
                            f['our_direction'] = our_dir
                        f['yield_pct'] = yield_pct
                        f['our_price_form'] = '收益率'
                        raw_tok_map['yield_pct'] = (raw_price_token, price_notation)
                    target_inq['last_proposer'] = 'counter'
                    target_inq.pop('has_pending_ask', None)
                else:
                    is_trial = _is_trial_price(ln)
                    # 双边盘本身不确定方向。对手随后明确报价，且与原盘同券同侧同价时再补齐。
                    if ((not before_f.get('our_direction') or before_f.get('our_direction_source') == 'default_bid')
                            and our_dir in ('bid', 'ofr') and yield_pct is not None
                            and not is_trial and not issues and not gate_reasons and same_message_quote is None
                            and not (QUESTION_MARKER_RE.search(raw_ln) or CONDITIONAL_RE.search(raw_ln)
                                     or ACK_CTX_NEGATION_RE.search(raw_ln))):
                        book = _counter_book_leg_for_reply(
                            state, line_message, target_inq, speaker_side, yield_pct,
                            named=bool(new_code or new_name or explicit_ancs), refs=refs,
                        )
                        if book is not None:
                            f['our_direction'] = our_dir
                            f['our_direction_source'] = 'counter_quote'
                            book_size = book.get(speaker_side + '_volume_wan')
                            if volume_wan is None and f.get('counter_volume_wan') is None and book_size:
                                f['counter_volume_wan'] = book_size
                                target_inq['last_vol_proposer'] = 'counter'
                    if yield_pct is not None:
                        f['counter_yield_pct'] = yield_pct
                        f['counter_price_form'] = '收益率'
                        if digit_tokens and reaffirmed:
                            state['sources'][mid].update(
                                reaffirmed_inquiry_id=target_inq['inquiry_id'], dialog_signature=_dialog_signature(message))
                        raw_tok_map['counter_yield_pct'] = (raw_price_token, price_notation)
                        if not is_trial:
                            target_inq['firm_counter_yield_pct'] = yield_pct
                    if net_price is not None:
                        f['counter_net_price'] = net_price
                        f['counter_price_form'] = '净价'
                        raw_tok_map['counter_net_price'] = (raw_price_token, 'NET_PRICE')
                    if full_price is not None:
                        f['counter_full_price'] = full_price
                        f['counter_price_form'] = '全价'
                        raw_tok_map['counter_full_price'] = (raw_price_token, 'FULL_PRICE')
                    if volume_wan is not None:
                        f['counter_volume_wan'] = volume_wan
                        _set_size_parts(f, size_parts, 'counter_')
                        target_inq['last_vol_proposer'] = 'counter'
                        raw_tok_map['counter_volume_wan'] = (raw_vol_token, None)
                        # P1-02: 对手明确说「能出 3k」等出券报量时，确保本方方向为 bid（若原方向未定或默认），并只更新 ofr_volume_wan=3000 不编造对手收益率
                        if (re.search(r'(?:能|可|可以|还)?出', ln)
                                and not (_AMEND_REFUSAL.search(ln) or CONDITIONAL_RE.search(ln) or QUESTION_MARKER_RE.search(ln))
                                and (f.get('our_direction') in (None, '') or f.get('our_direction_source') == 'default_bid')):
                            f['our_direction'] = 'bid'
                            f.pop('our_direction_source', None)
                        # 对手已有价时保留。仅补量承接的价格属于议价，不能升级成明确的对手实盘。
                        if not stated_price and not referenced and not issues and not gate_reasons and volume_wan > 0:
                            carry = _price_for_counter_size(state, message, target_inq, before_f, raw_vol_token)
                            if carry is None and _counter_accepts_quoted_size(state, line_message, target_inq, before_f, volume_wan):
                                carry = before_f['yield_pct']
                            if carry is not None:
                                f['counter_yield_pct'] = carry
                                f['counter_price_form'] = '收益率'
                                target_inq['counter_price_basis'] = {
                                    'field':'yield_pct','source_message_id':target_inq.get('updated_message_id'),
                                    'source_version':target_inq.get('version'), 'amount_reply_id':mid,
                                }
                            elif (not any(f.get('counter_' + key) is not None for key in _OFFER_PRICE_KEYS)
                                  and f.get('yield_pct') is not None and re.search(r'给|可以|能出', ln)
                                  and not (target_inq.get('has_pending_ask') and re.search(r'能出', ln))
                                  and not (_AMEND_REFUSAL.search(ln) or CONDITIONAL_RE.search(ln))):
                                f['counter_yield_pct'] = f['yield_pct']
                                f['counter_price_form'] = '收益率'
                                if _num_close(before_f.get('volume_wan'),volume_wan):
                                    target_inq['firm_counter_yield_pct'] = f['yield_pct']
                            elif (message.get('conversation_type') != 'group'
                                  and raw_vol_token
                                  and before_f.get('our_direction') == 'bid'
                                  and before_f.get('our_direction_source') != 'default_bid'
                                  and before_f.get('yield_pct') is not None
                                  and before_f.get('net_price') is None and before_f.get('full_price') is None
                                  and target_inq.get('last_proposer') == 'our'
                                  and target_inq.get('has_pending_ask') is True
                                  and not (_AMEND_REFUSAL.search(ln) or CONDITIONAL_RE.search(ln)
                                           or ACK_CTX_NEGATION_RE.search(ln) or QUESTION_MARKER_RE.search(ln))
                                  and re.fullmatch(
                                      r'(?:可以|能)?给(?:你|您)?\s*' + re.escape(raw_vol_token) + r'[吧了呀哈~～!！。]*',
                                      _strip_confirm_decor(_ack_core(ln)), re.I)
                                  and _same_recent_dialog(
                                      (state.get('sources') or {}).get(target_inq.get('updated_message_id')) or {}, message)):
                                f['counter_yield_pct'] = before_f['yield_pct']
                                f['counter_price_form'] = '收益率'
                                target_inq['counter_price_basis'] = {
                                    'field': 'yield_pct', 'source_message_id': target_inq.get('updated_message_id'),
                                    'source_version': target_inq.get('version'), 'amount_reply_id': mid,
                                }
                    if (yield_pct is not None and not is_trial) or volume_wan is not None or net_price is not None or full_price is not None:
                        target_inq['last_proposer'] = 'counter'
                        target_inq.pop('has_pending_ask', None)
                if not target_inq.get('counterparty_sender_id') and line_message.get('sender_id'):
                    target_inq['counterparty_sender_id'] = line_message.get('sender_id')
                if settlement_raw:
                    f['settlement_raw'] = settlement_raw
                    enrich_delivery_date_fields(f, message.get('message_time'))

            if availability:
                f['our_direction'] = our_dir
                f['our_direction_source'] = 'priced_availability'
                target_inq['has_pending_ask'] = True
            if has_take_confirm:
                target_inq['status'] = 'matched'
                if not cash_offer and f.get('yield_pct') is None and f.get('counter_yield_pct') is not None:
                    f['yield_pct'] = f['counter_yield_pct']
                if f.get('volume_wan') is None and f.get('counter_volume_wan') is not None:
                    f['volume_wan'] = f['counter_volume_wan']
                    f['remaining_volume_wan'] = f['volume_wan']
            elif is_partial_confirm:
                # 若我方点量不超过对手盘口量则进入待成交 matched，超过对手盘口量（如 R215 要5000 > 对手3000）则保持 negotiating
                c_vol = f.get('counter_volume_wan')
                o_vol = f.get('volume_wan')
                if c_vol is not None and o_vol is not None and o_vol > c_vol:
                    target_inq['status'] = 'negotiating'
                elif (any(f.get(k) is not None for k in _OFFER_PRICE_KEYS)
                      and all(f.get('counter_' + k) == f.get(k) for k in _OFFER_PRICE_KEYS)):
                    target_inq['status'] = 'matched'
            elif has_done_tail and f.get('our_direction_source') != 'default_bid':
                target_inq['status'] = 'matched'
            elif target_inq['status'] == 'inquiring' and not is_sent and (yield_pct is not None or volume_wan is not None):
                target_inq['status'] = 'negotiating'

            _enrich_inquiry_bid_ofr_highlight(target_inq)
            changed = (f != before_f) or has_done_tail or has_take_confirm
            if changed:
                target_inq['version'] += 1
                target_inq['updated_message_id'] = mid
                target_inq['updated_turn_seq'] = state.get('turn_seq', 0)
                target_inq['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time')) or target_inq.get('updated_epoch_hours')
                if mid not in target_inq['source_message_ids']:
                    target_inq['source_message_ids'].append(mid)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=target_inq,
                    before_fields=before_f,
                    after_fields=f,
                    attribution_level=attr_level,
                    raw_tokens=raw_tok_map,
                    message_id=mid,
                )

            if has_done_tail and f.get('our_direction_source') != 'default_bid' and deal_results is not None and not deal_results:
                _emit_oral_done_deal(
                    state,
                    target_inq,
                    target_anc,
                    line_message,
                    deal_results,
                    current_items,
                    raw_ln,
                    explicit_volume_wan=volume_wan,
                    proposal=before_f,
                )
            else:
                _set_focus(state, target_inq['inquiry_id'])

            _upsert_bond_anchor(
                state,
                bond_code=f.get('bond_code'),
                market=f.get('market'),
                bond_name=f.get('bond_name'),
                last_yield_pct=yield_pct or counter_override_y,
                net_price=f.get('net_price'),
                full_price=f.get('full_price'),
                inquiry_id=target_inq['inquiry_id'],
                message_id=mid,
            )
            current_items.append(copy.deepcopy(target_inq))
            target_inquiry_ids.append(target_inq['inquiry_id'])
            _link_message_entity(state, mid, target_inq['inquiry_id'])
            attribution_records.append((attr_level, attr_reason))

            if seg_rec is not None:
                seg_rec.target_refs.append(target_inq['inquiry_id'])
                diff_keys = [k for k in f if f.get(k) != before_f.get(k)]
                seg_rec.written_fields.extend(diff_keys)
                seg_rec.last_proposer = target_inq.get('last_proposer')
                if has_done_tail or has_take_confirm:
                    seg_rec.speech_act = 'PURE_CONFIRM'
                elif is_partial_confirm:
                    seg_rec.speech_act = 'PARTIAL_CONFIRM'
                elif account_raw or (settlement_raw and yield_pct is None and volume_wan is None):
                    seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                else:
                    seg_rec.speech_act = 'QUOTE_PROPOSE'

            if has_done_tail or has_take_confirm:
                tag = 'MATCH_CONFIRM'
            elif account_raw or (settlement_raw and yield_pct is None and volume_wan is None):
                tag = 'SUPPLEMENT'
            elif is_sent:
                tag = 'MODIFY' if (before_f.get('yield_pct') is not None or before_f.get('volume_wan') is not None) else 'NEW_INQUIRY'
            else:
                tag = 'COUNTER_QUOTE'
            if tag not in intents:
                intents.append(tag)
        else:
            # 情况 C：开启一笔新询价单（R3 第4条 + K1/K2/K4 边界）
            if independent and target_inq and not same_message_anchor:
                old = target_inq['fields']
                if not our_dir and (referenced or re.search('同券|同一只',raw_ln)):
                    our_dir = old.get('our_direction') if old.get('our_direction_source')!='default_bid' else None
                # 明确另报只继承已唯一定位的券身份，不沿用此前的报价编号、另一侧量价或产品户。
                if target_anc:
                    target_anc = {k:target_anc.get(k) for k in ('bond_code','market','bond_name','tenor_raw')}
            anchor_qid = (target_anc or {}).get('last_quote_id')
            closed_quote = bool(anchor_qid and anchor_qid in _closed_quote_ids(state))
            # 对手名称只能补充已定位的业务。单独行权说明还可承接本日有效盘口。
            if not (has_inquiry_slot or new_inquiry_speech or has_take_confirm
                    or (deal_ex_flag and anchor_qid and not closed_quote
                        and _can_supplement_exercise(state, line_message, anchor_qid))):
                gate_reasons.append('HOLD_CHAT')
                if rep is not None:
                    rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                attribution_records.append(('NONE', '仅有成交辅助信息，未找到可补充的成交'))
                continue
            if not eff_code and not eff_name and target_inq is not None and new_inquiry_speech:
                tf_reopen = target_inq.get('fields') or {}
                eff_code = tf_reopen.get('bond_code')
                eff_name = tf_reopen.get('bond_name')
                eff_mkt = tf_reopen.get('market')
            if not eff_code and not eff_name and not is_standalone_trade_tuple:
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                continue
            if not eff_code and not eff_name and is_standalone_trade_tuple:
                attr_level = 'NEW_ENTITY'
                attr_reason = '直接提取现券报价/交割要素（待绑定具体现券）'
            # 新挂单可以沿用券标识，不能绑定已经结案的旧档。
            if closed_quote and has_done_tail and not new_inquiry_speech and all(
                value is None for value in (yield_pct, net_price, full_price, volume_wan)
            ):
                # 口头复诵没有新的价格和数量，不能从已结案报价生成空询价或另一张成交。
                gate_reasons.append('DEAL_LOCKED')
                intents.append('ACK')
                continue
            inq_id = _alloc_id(state, 'inquiry', 'si')
            rel_qids = [anchor_qid] if anchor_qid and not closed_quote else []
            anc_book_src = None if closed_quote else (target_anc or {}).get('book_source')
            inferred_anc_dir = None
            if target_anc and anc_book_src == 'received':
                aq_side = target_anc.get('quote_side')
                if aq_side == 'ofr':
                    inferred_anc_dir = 'bid'
                elif aq_side == 'bid':
                    inferred_anc_dir = 'ofr'
            eff_dir = our_dir or (tranche and tranche['fields'].get('our_direction')) or inferred_anc_dir
            eff_opp_y_key = ('ofr_yield_pct' if eff_dir == 'bid' else 'bid_yield_pct') if eff_dir in ('bid', 'ofr') else None
            eff_opp_v_key = ('ofr_volume_wan' if eff_dir == 'bid' else 'bid_volume_wan') if eff_dir in ('bid', 'ofr') else None
            is_same_msg_take = bool(
                is_sent
                and same_message_anchor is not None
                and yield_pct is None
                and re.search(r'可以点|点吧|点了|点|要了|收了|给我|给你', ln)
            )
            is_bare_na_on_quote = bool(is_sent and _strip_confirm_decor(ln) == '拿' and yield_pct is None and volume_wan is None)

            if is_sent:
                if yield_pct is not None or selected_lot:
                    eff_our_y = yield_pct
                elif tranche:
                    eff_our_y = tranche['fields'].get('yield_pct')
                elif counter_override_y is not None:
                    eff_our_y = None
                elif is_bare_na_on_quote and target_anc and target_anc.get('bid_yield_pct') is not None and target_anc.get('ofr_yield_pct') is not None:
                    eff_our_y = target_anc['bid_yield_pct']
                elif is_same_msg_take or has_take_confirm:
                    eff_our_y = _anchor_reference_yield(target_anc, eff_dir)
                    if eff_our_y is None and is_same_msg_take:
                        eff_our_y = _mention_price(state, target_anc, eff_dir)
                elif volume_wan is not None and re.search(r'可以|也行|没问题', ln) and target_anc is not None:
                    eff_our_y = _anchor_reference_yield(target_anc, eff_dir)
                else:
                    eff_our_y = None

                # R3 第4条 / K1：我方结构化行情+非标准短语有明确价格时只更新我方量价方向，绝不更新对手方价量；
                # 仅当无新报价的纯拍板（如 R4 "3k 可以点"）或锚点来自对手方发来的盘口（anc_book_src == 'received'）时承接锚点价。
                eff_our_v = volume_wan if volume_wan is not None else (
                    ((target_anc or {}).get(eff_opp_v_key) if eff_opp_v_key else None)
                    if (is_same_msg_take or (has_take_confirm and anc_book_src == 'received'))
                    else None
                )
                if counter_override_y is not None:
                    eff_counter_y = counter_override_y
                elif is_same_msg_take or anc_book_src == 'received':
                    eff_counter_y = (target_anc or {}).get(eff_opp_y_key) if eff_opp_y_key else None
                else:
                    eff_counter_y = None

                if is_same_msg_take and not sent_reference:
                    eff_counter_v = ((target_anc or {}).get(eff_opp_v_key) if eff_opp_v_key else None) or eff_our_v
                elif anc_book_src == 'received':
                    # S1 / K3：承接对手盘口时价量同侧一起取（我方光秃秃一个「拿」也一样，如 R136 25石交02 ofr 1.79/7000）
                    eff_counter_v = (target_anc or {}).get(eff_opp_v_key) if eff_opp_v_key else None
                else:
                    eff_counter_v = None
            else:
                # 对手方发起询价/定向报价（如 R34 "行情+2.26 给你 2k"、R42 "行情+给你 2k"、S14 "Ofr好到1.75，你Bid1.82"）
                # S4：单独「你Bid/你Ofr + 价」写我方价，对手价量按 K3 取同消息盘口对侧（R177：我方 bid 2.64，对手 ofr 2.60/4500）
                eff_our_y = yield_pct if (dual_broker_m or you_side_m is not None) else None
                eff_our_v = None
                if you_side_m is not None:
                    eff_counter_y = (target_anc or {}).get(eff_opp_y_key) if eff_opp_y_key else None
                else:
                    eff_counter_y = (
                        counter_override_y
                        if counter_override_y is not None
                        else (yield_pct if yield_pct is not None else ((target_anc or {}).get(eff_opp_y_key) if eff_opp_y_key else None))
                    )
                eff_counter_v = (
                    volume_wan
                    if volume_wan is not None
                    else ((target_anc or {}).get(eff_opp_v_key) if eff_opp_v_key else None)
                )

            our_p_form = price_form_detected if (is_sent and price_form_detected) else '收益率'
            if not is_sent and price_form_detected:
                cnt_p_form = price_form_detected
                cnt_net_p = net_price if price_form_detected == '净价' else None
                cnt_full_p = full_price if price_form_detected == '全价' else None
            elif is_sent and anc_book_src == 'received' and eff_counter_y is None and (target_anc or {}).get('full_price') is not None:
                cnt_p_form = '全价'
                cnt_net_p = None
                cnt_full_p = target_anc['full_price']
            elif is_sent and anc_book_src == 'received' and eff_counter_y is None and (target_anc or {}).get('net_price') is not None:
                cnt_p_form = '净价'
                cnt_net_p = target_anc['net_price']
                cnt_full_p = None
            else:
                cnt_p_form = '收益率'
                cnt_net_p = None
                cnt_full_p = None

            mentioned = _mentioned_terms(state, target_anc) if is_sent and (target_anc or {}).get('mention_source') else None
            mention_size = None
            if (mentioned and not (issues or referenced or selected_lot or has_take_confirm or has_done_tail
                                   or availability or tranche or line_had_conditional_stripped)
                    and eff_our_v is None and eff_counter_y is None and eff_counter_v is None):
                mention_size = _priced_mention_volume(state, message, target_anc, mentioned, eff_dir, yield_pct)
                if mention_size is not None:
                    eff_our_v = mention_size
            inq = {
                'inquiry_id': inq_id,
                'business_quote_id': 'sqi-' + inq_id.split('-', 1)[1],
                'related_quote_ids': rel_qids,
                'version': 1,
                'status': 'matched' if (has_done_tail or has_take_confirm) else ('inquiring' if is_sent else 'negotiating'),
                'created_by_our': is_sent,
                'our_participated': is_sent,
                'created_message_id': mid,
                'updated_message_id': mid,
                'updated_turn_seq': state.get('turn_seq', 0),
                'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
                'source_message_ids': [mid],
                'counterparty_sender_id': message.get('sender_id') if not is_sent else None,
                'last_proposer': 'our' if is_sent else 'counter',
                'last_vol_proposer': ('our' if eff_our_v is not None else ('counter' if eff_counter_v is not None else None)),
                'firm_counter_yield_pct': eff_counter_y,
                'fields': {
                    'bond_code': eff_code,
                    'market': eff_mkt,
                    'bond_name': eff_name,
                    'tenor_raw': (target_anc or {}).get('tenor_raw'),
                    'our_direction': eff_dir,
                    'yield_pct': eff_our_y,
                    'counter_yield_pct': eff_counter_y,
                    'volume_wan': eff_our_v,
                    'counter_volume_wan': eff_counter_v,
                    'filled_volume_wan': 0.0,
                    'remaining_volume_wan': eff_our_v,
                    'net_price': net_price if is_sent else None,
                    'full_price': full_price if is_sent else None,
                    'counter_net_price': cnt_net_p,
                    'counter_full_price': cnt_full_p,
                    'our_price_form': our_p_form,
                    'counter_price_form': cnt_p_form,
                    'exercise_flag': '行权' if '行权' in ln else ('到期' if '到期' in ln else (mentioned or target_anc or {}).get('exercise_flag')),
                    'settlement_raw': settlement_raw,
                    'our_account_raw': account_raw,
                    'account_allocations': [],
                    'counterparty_institution_raw': message.get('counterparty_name'),
                    'counterparty_institution_from_session': bool(message.get('counterparty_name')),
                    'broker_raw': None,
                    'price_notation': price_notation or 'ABSOLUTE',
                    'raw_price_token': raw_price_token,
                    'anchor_yield_pct': anchor_ref_y or eff_counter_y or eff_our_y,
                },
            }
            if mention_size is not None:
                inq['bond_info_source_id'] = target_anc['mention_source']
            if availability:
                inq['fields']['our_direction_source'] = 'priced_availability'
                inq['has_pending_ask'] = True
            if selected_lot:
                inq['selected_quote_lot'] = selected_lot['selection']
            if invalid_size:
                inq['fields']['invalid_volume'] = True
            if len(size_parts) > 1:
                _set_size_parts(inq['fields'], size_parts, '' if is_sent else 'counter_')
            if line_has_pending_ask or (is_sent and AVAILABILITY_ASK_RE.search(seg_text_base)):
                inq['has_pending_ask'] = True
            enrich_delivery_date_fields(inq['fields'], message.get('message_time'))
            # 行情快照只供展示。与原档解绑不应擦掉可追溯的历史盘口。
            if not closed_quote:
                _stamp_counter_market_from_anchor(state, inq, target_anc)
            if not is_sent and not referenced and closed_quote:
                _renewed_counter_price(state, line_message, ln, inq, anchor_qid)
            if is_sent and (eff_code or eff_name):
                linked_fid = _link_inquiry_to_fuzzy_if_candidate(state, inq, _bond_key(eff_code, eff_name))
                if linked_fid and target_fuzzy_inquiry_ids is not None and linked_fid not in target_fuzzy_inquiry_ids:
                    target_fuzzy_inquiry_ids.append(linked_fid)
            _enrich_inquiry_bid_ofr_highlight(inq)
            if digit_tokens and pending_unanchored_tok:
                inq['pending_shorthand_token'] = pending_unanchored_tok
            state['inquiries'].append(inq)
            can_instant_oral_deal = bool(
                has_done_tail
                and deal_results is not None
                and not deal_results
                and (eff_code or eff_name)
                and (eff_our_y is not None or eff_counter_y is not None or net_price is not None or full_price is not None)
                and (eff_our_v is not None or eff_counter_v is not None)
            )
            if can_instant_oral_deal:
                _emit_oral_done_deal(state, inq, target_anc, message, deal_results, current_items, raw_ln, explicit_volume_wan=volume_wan)
            else:
                if has_done_tail and not can_instant_oral_deal:
                    inq['status'] = 'inquiring' if is_sent else 'negotiating'
                _set_focus(state, inq_id)
            current_items.append(copy.deepcopy(inq))
            target_inquiry_ids.append(inq_id)
            if rel_qids:
                target_quote_ids.extend(rel_qids)
            _link_message_entity(state, mid, inq_id)
            if eff_code or eff_name:
                _upsert_bond_anchor(
                    state,
                    bond_code=eff_code,
                    market=eff_mkt,
                    bond_name=eff_name,
                    last_yield_pct=eff_our_y or eff_counter_y,
                    net_price=net_price,
                    full_price=full_price,
                    inquiry_id=inq_id,
                    message_id=mid,
                )
            if seg_rec is not None:
                seg_rec.target_refs.append(inq_id)
                seg_rec.speech_act = 'PURE_CONFIRM' if (has_done_tail or has_take_confirm) else 'QUOTE_PROPOSE'
                seg_rec.written_fields.extend([
                    k for k in ('bond_code', 'bond_name', 'our_direction', 'yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan', 'settlement_raw', 'our_account_raw')
                    if inq['fields'].get(k) is not None
                ])
                seg_rec.last_proposer = inq.get('last_proposer')
            attribution_records.append((attr_level, attr_reason))
            tag = 'MATCH_CONFIRM' if (has_done_tail or has_take_confirm) else ('NEW_INQUIRY' if is_sent else 'COUNTER_QUOTE')
            if tag not in intents:
                intents.append(tag)

    if rep is not None and rep.cur is not None:
        rep.close_line()


# ===== 确认链（业务 2026-12-13 裁决）：口头成交、机器人首次/二次确认单、中介成交单确认同一笔成交 =====
_CHAIN_ROBOT_STAGES = ('first_confirm', 'double_confirm', 'robot_confirm')
_CHAIN_BROKER_STAGES = ('broker_ticket',)
# 吸收时允许补充的非锁定字段（债券、价格、方向、量不改）
_DEAL_CHAIN_SUPPLEMENT_KEYS = (
    'agreement_no', 'counterparty_name', 'counterparty_from_session', 'seller_raw', 'buyer_raw', 'settlement_raw', 'clearing_time',
    'our_account_raw', 'counterparty_account_raw', 'volume_parts_wan',
    'delivery_date', 'delivery_date_cn', 'delivery_date_full_cn', 'settlement_form', 'settlement_date_short', 'settlement_date_display',
    'exercise_flag', 'exercise_type', 'is_exercise', 'tenor_raw', 'broker_raw', 'leg_no', 'bond_code', 'market', 'confirmation_stage',
)
_DEAL_CHAIN_TOP_KEYS = ('status', 'version', 'updated_message_id', 'confirmation_stage', 'confirmation_chain')


def _norm_deal_bond_name(name: str | None) -> str:
    return re.sub(r'\s+|\([^()]*\)|BC$', '', str(name or '')).upper()


def _norm_cp_name(name: str | None) -> str:
    s = norm_spot_text(str(name or ''))
    return re.sub(r'[\s,，。.、:：;；]|（[^（）]*）|\([^()]*\)', '', s)


def _norm_settlement_key(raw: str | None, message_time: str | None) -> tuple[str | None, int | None] | None:
    """清算按「日期+速度」规范化：(MM.DD 或 None, 速度 N 或 None)。今天/明天/后天按消息日期换算成日期；
    不做 T+N 换算等价（12.19+1 与 12.20+0 不同）。解析不出日期也解析不出速度时返回 None（不可比）。"""
    s = norm_spot_text(str(raw or '')).replace(' ', '')
    if not s:
        return None
    date = None
    m = (re.search(r'(?<!\d)(\d{1,2})[.\-/月](\d{1,2})(?!\d)', s)
         or re.search(r'(?<!\d)(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])(?=\+\d)', s))
    if m:
        date = f'{int(m.group(1)):02d}.{int(m.group(2)):02d}'
    else:
        rel = {'今天': 0, '今日': 0, '明天': 1, '明日': 1, '后天': 2}
        for w, off in rel.items():
            if w in s and message_time:
                base = _parse_beijing_date(message_time)
                if base is not None:
                    d = base + timedelta(days=off)
                    date = f'{d.month:02d}.{d.day:02d}'
                else:
                    date = None
                break
    sp = re.search(r'\+\s*(\d+)', s)
    speed = int(sp.group(1)) if sp else None
    if date is None and speed is None:
        return None
    return date, speed


def _settlement_conflict(a: tuple | None, b: tuple | None) -> bool:
    if a is None or b is None:
        return False
    if a[0] and b[0] and a[0] != b[0]:
        return True
    return a[1] is not None and b[1] is not None and a[1] != b[1]


def _deal_message_time(state: dict, deal: dict) -> str | None:
    src = (state.get('sources') or {}).get(str(deal.get('updated_message_id') or deal.get('source_message_id') or '')) or {}
    return src.get('message_time')


def _deal_chain(deal: dict) -> list[dict]:
    chain = deal.get('confirmation_chain')
    if isinstance(chain, list) and chain:
        return chain
    stage = deal.get('confirmation_stage') or (deal.get('fields') or {}).get('confirmation_stage')
    return [{'stage': stage, 'message_id': deal.get('source_message_id')}] if stage else []


def _deal_bond_same(deal_fields: dict, deal_dict: dict, *, complete_inquiry=False) -> bool:
    def identity(fields):
        code, _, suffix = str(fields.get('bond_code') or '').upper().partition('.')
        return code, suffix or fields.get('market')

    c1, a = identity(deal_fields)
    c2, b = identity(deal_dict)
    if a and b and a != b:
        return False
    if c1 and c2:
        return c1 == c2 and not _bond_identity_conflict(deal_fields.get('bond_name'), deal_dict.get('bond_name'))
    n1, n2 = _norm_deal_bond_name(deal_fields.get('bond_name')), _norm_deal_bond_name(deal_dict.get('bond_name'))
    return bool(n1 and n2 and (n1 == n2 or (
        complete_inquiry and not c1 and c2 and deal_dict.get('our_direction')
        and _bond_name_extension(n1, n2)
    )))


def _inquiry_on_message_day(state, inquiry, message):
    source = state.get('sources', {}).get(inquiry.get('created_message_id')) or {}
    day = _business_date(source) if source.get('message_time') else state.get('business_date')
    return not day or day == _business_date(message)


def _confirmed_receipt_target(state, candidates, ticket, message):
    """双方在本日已明确点名确认且原询价无价量，仅以本日首张完整单补足价量。"""
    if (len(candidates) != 1 or message.get('conversation_type') == 'group'
            or ticket.get('confirmation_stage') != 'broker_ticket'
            or not ticket.get('bond_code') or not ticket.get('bond_name')
            or not ticket.get('volume_wan') or not any(ticket.get(k) is not None for k in _OFFER_PRICE_KEYS)):
        return None
    order = candidates[0]
    f = order['fields']
    src = state['sources'].get(order.get('unpriced_proposal_message_id'))
    ack = state['sources'].get(order.get('unpriced_ack_message_id'))
    if (not src or not ack or order.get('unpriced_ack_version') != order.get('version')
            or order.get('updated_message_id') != src['message_id']
            or {src.get('message_direction'), ack.get('message_direction')} != {'sent', 'received'}
            or any(m.get('withdrawn') or _business_date(m) != _business_date(message) for m in (src, ack))
            or order.get('status') != 'matched' or _is_focus_closed(state, order)
            or ticket.get('our_direction') not in ('bid', 'ofr') or f.get('our_direction') != ticket['our_direction']
            or f.get('our_direction_source') == 'default_bid' or _ticket_product_conflict(f, ticket)
            or _norm_bond_name_key(f.get('bond_name')) != _norm_bond_name_key(ticket['bond_name'])
            or any(f.get(prefix + k) is not None for prefix in ('', 'counter_', 'bid_', 'ofr_')
                   for k in (*_OFFER_PRICE_KEYS, 'volume_wan'))):
        return None
    raw = norm_spot_text(src.get('raw_text') or '')
    if not (ticket['bond_name'] in raw or str(ticket['bond_code']).split('.')[0] in raw):
        return None
    speaker = src if src['message_direction'] == message.get('message_direction') else ack
    if (speaker.get('sender_id') and message.get('sender_id')
            and str(speaker['sender_id']) != str(message['sender_id'])):
        return None
    return order


_CP_ENTITY_SUBSIDIARY_TAGS = (
    '理财', '资管', '资产管理', '基金', '信托', '租赁', '金租', '保险', '人寿', '财险', '期货', '消费金融', '消金',
)


_GENERIC_CP_TYPE_WORDS = frozenset({'银行', '证券', '基金', '信托', '理财', '保险', '期货', '资管'})


def _counterparty_names_compatible(cp: str, other: str) -> bool:
    """RULE-P1-1：允许前缀/词根对齐的简称与法定全称匹配（如『兴银理财』↔『兴银理财有限责任公司』），
    排除母行与子公司牌照差异（如『甲银行』vs『甲银行理财』）及非同源尾部子串（如『国信』vs『交银国信』）。"""
    if not cp or not other or cp == other:
        return True
    longer, shorter = (other, cp) if len(other) >= len(cp) else (cp, other)
    if longer.startswith(shorter):
        extra = longer[len(shorter):]
    elif longer.startswith('中国' + shorter) and len(shorter) >= 2 and shorter not in _GENERIC_CP_TYPE_WORDS:
        extra = longer[2 + len(shorter):]
    else:
        return False
    return not any(tag in extra for tag in _CP_ENTITY_SUBSIDIARY_TAGS)


def _ticket_product_conflict(fields: dict, ticket: dict) -> bool:
    return any(
        fields.get(key) and ticket.get(key) and _product_key(fields[key]) != _product_key(ticket[key])
        for key in ('our_account_raw', 'counterparty_account_raw')
    )


def _agreement_conflict(fields: dict, ticket: dict) -> bool:
    old, new = fields.get('agreement_no'), ticket.get('agreement_no')
    return bool(old and new and old != new)


_TICKET_INST_EXTRACT_RE = re.compile(
    r'^(.+?(?:证券资产管理|证券资管|银行理财|银行资产管理|银行资管|基金资产管理|基金管理|基金资管|'
    r'保险资产管理|保险资管|信托资产管理|期货资产管理|期货资管|理财有限责任公司|资产管理|金融租赁|财务公司|'
    r'理财|银行|证券|信托|基金|保险|资管|期货)(?:股份有限公司|有限责任公司|有限公司)?)'
)


def _ticket_institution(fields: dict) -> str:
    """只比较明确的机构。账户换名、空白占位和会话联系人不能充当另一个机构。"""
    raw = str(fields.get('counterparty_name') or '').strip()
    if not raw or fields.get('counterparty_from_session') or raw in ('【】', '待定', '待补'):
        return ''
    if raw == fields.get('counterparty_account_raw'):
        org = _TICKET_INST_EXTRACT_RE.match(raw)
        return _norm_cp_name(org[1]) if org else ''
    return _norm_cp_name(raw)


def _dialog_institution(message: dict) -> str:
    """单聊的机构列独立于联系人。空值、联系人占位及中介装饰不锁定交易主体。"""
    if message.get('conversation_type') == 'group':
        return ''
    org = _norm_cp_name(message.get('counterparty_institution'))
    if org in ('', '【】', '待定', '待补', '未知', '-', '--') or not strip_broker_decor(org).strip():
        return ''
    if org == _norm_cp_name(message.get('counterparty_name')) and not _NAMED_TRADE_PARTY.fullmatch(org):
        return ''
    return org


def _bound_institution(fields: dict, message: dict) -> str:
    """口头成交常只保留会话联系人。即使该字段未补全，独立的对方机构仍然有效。"""
    return _ticket_institution(fields) or _dialog_institution(message)


def _opposite_institution_conflict(fields: dict, ticket: dict, message: dict) -> bool:
    original = _bound_institution(fields, message)
    other = _ticket_institution(ticket)
    return not (_counterparty_names_compatible(original, other) or _ticket_party_matches(other, original))


def _new_inquiry_since_deal(state: dict, deal: dict, ticket: dict) -> bool:
    """明确重新询价后即使再次成交的四要素相同，也不按无号回单吞掉新一笔。
    - 对已确认（含 broker_ticket）成交：只排除 cancelled / expired 询价，后续「继续要→done」建出的已匹配续询价仍隔离旧笔；
    - 对尚待确认（oral_done）成交：忽略已 matched / deal_locked 询价，避免同一会话后一笔口头单阻断前一笔按机构核销。"""
    seen = state.get('seen_message_ids') or []
    old = deal.get('source_message_id')
    later = set(seen[seen.index(old) + 1:]) if old in seen else set(seen)
    already_broker_confirmed = any(c.get('stage') in _CHAIN_BROKER_STAGES for c in _deal_chain(deal))
    excluded_statuses = ('cancelled', 'expired') if already_broker_confirmed else ('cancelled', 'expired', 'matched', 'deal_locked')
    for inq in state.get('inquiries') or []:
        if (inq.get('inquiry_id') == deal.get('inquiry_id')
                or inq.get('status') in excluded_statuses
                or inq.get('created_message_id') not in later
                or not _deal_bond_same(inq['fields'], ticket)):
            continue
        source = state.get('sources', {}).get(inq['created_message_id']) or {}
        speech = norm_spot_text(source.get('raw_text') or '')
        if (_NEW_INQUIRY_VOLUME_RE.search(speech) or _NEW_TRADE_RE.search(speech)
                or re.fullmatch(r'(?:来|拿|继续出|继续要)[吧啊哈哦\s]*', speech)):
            return True
    return False


def _independent_ticket(state, ticket, message):
    """另开指令可在单据前单独发。不能因为那句尚未建询价就反向确认前一笔。"""
    if message.get('target_quote_id') or _build_reference_context(state, message).get('has_reference'):
        return False
    # W05: 带非空约定号且与当日已存活跃成交四要素完全一致、无产品冲突时，视为同笔重复回单而非独立另开
    ag_no = ticket.get('agreement_no')
    if ag_no:
        for d in _live_deals(state):
            if (
                _deal_on_message_day(state, d, message)
                and d['fields'].get('agreement_no') == ag_no
                and _ticket_identity_matches(d['fields'], ticket)
                and _num_close(d['fields'].get('volume_wan'), ticket.get('volume_wan'))
                and not _ticket_product_conflict(d['fields'], ticket)
            ):
                return False
    identity = _bond_identity_keys(ticket.get('bond_code'), ticket.get('bond_name'))

    def directed_here(line, *, inquiry=False):
        if not (_NEW_TRADE_RE.search(line) or (inquiry and _NEW_INQUIRY_VOLUME_RE.search(line))):
            return False
        if (_AMEND_REFUSAL.search(line) or ACK_CTX_NEGATION_RE.search(line)
                or CONDITIONAL_RE.search(line) or QUESTION_MARKER_RE.search(line)):
            return False
        # 同一消息可能既发另一只券的新询价，又确认本券。只在指令所在行找它点名的券。
        keys = _mentioned_bond_keys(state, line)
        return not keys or bool(keys & identity)

    raw = _ack_core(message.get('raw_text') or '')
    if any(directed_here(line) for line in raw.splitlines()):
        return True
    seen = state.get('seen_message_ids') or []
    if len(seen) < 2:
        return False
    mid = seen[-2]
    prev = state['sources'].get(mid) or {}
    text = _ack_core(prev.get('raw_text') or '')
    if (prev.get('withdrawn') or prev.get('has_reference') or _business_date(prev) != _business_date(message)
            or not any(directed_here(line, inquiry=True) for line in text.splitlines())):
        return False
    linked = state.get('message_quote_links', {}).get(mid, ())
    if any(d.get('deal_id') in linked for d in state.get('deals', ())):
        return False
    keys = _source_bond_keys(state, mid, prev)
    return not keys or bool(keys & identity)


def _different_trade_sender(state, deal, message):
    previous = state['sources'].get(deal.get('source_message_id')) or {}
    return bool(previous.get('sender_id') and message.get('sender_id')
                and previous.get('message_direction') == message.get('message_direction')
                and previous['sender_id'] != message['sender_id'])


def _same_trade_target(state: dict, ticket: dict, message: dict, *, separate_legs=False,
                       supplement=False, reserved=()) -> tuple[dict | None, str | None]:
    """同日同会话按约定号缩小范围，再核券、价、方向和数量。普通回单不授权改量。"""
    if ticket.get('confirmation_stage') not in (*_CHAIN_BROKER_STAGES, *_CHAIN_ROBOT_STAGES, 'summary_ticket'):
        return None, None
    if message.get('target_quote_id') or _build_reference_context(state, message)['has_reference']:
        return None, None
    number = ticket.get('agreement_no')
    used = (state.get('message_quote_links') or {}).get(message.get('message_id'), ())
    day = [d for d in _live_deals(state) if _deal_on_message_day(state, d, message)]
    numbered = [d for d in day if number and d['fields'].get('agreement_no') == number]
    candidates = []
    for d in numbered or day:
        if d['deal_id'] in reserved and not (supplement and d['deal_id'] in used):
            continue
        if d.get('status') == 'matched' and _different_trade_sender(state, d, message):
            continue
        f = d['fields']
        if (_agreement_conflict(f, ticket) or not _ticket_identity_matches(f, ticket)
                or not _amendment_name_matches(f, ticket)
                or not _num_close(f.get('volume_wan'), ticket.get('volume_wan'))):
            continue
        if not numbered and (
            not ticket.get('our_direction') or not f.get('our_direction')
            or _new_inquiry_since_deal(state, d, ticket)
        ):
            continue
        if separate_legs and d.get('confirmation_stage') == 'broker_ticket':
            # 同一消息的每张完整单据独立判读。相同量价不能覆盖其他对手、产品或独立分笔。
            if _opposite_institution_conflict(f, ticket, message):
                continue
            if supplement and d['deal_id'] in used:
                # 两张完整回单之间的明确补要素提示，允许补原单产品。交易主体仍须一致。
                candidates.append(d)
                continue
            if d['deal_id'] in used:
                # 项号只在原消息内标识独立行。跨消息复核时允许重新编号、重排和同笔改户。
                if (d.get('source_message_id') != message.get('message_id')
                        or _ticket_product_conflict(f, ticket)
                        or not (number and number == f.get('agreement_no'))
                        or (ticket.get('leg_no') is not None and f.get('leg_no') is not None
                            and ticket['leg_no'] != f['leg_no'])):
                    continue
        candidates.append(d)
    if candidates and not numbered and all(
            _opposite_institution_conflict(d['fields'], ticket, message) for d in candidates):
        # 不同的明确交易主体没有同笔依据。保留独立完整分单供核对，不能覆盖原机构或核销原询价。
        return None, 'DEAL_COUNTERPARTY_CONFLICT'
    if separate_legs and len(candidates) > 1:
        same_product = [d for d in candidates if not _ticket_product_conflict(d['fields'], ticket)]
        candidates = same_product or candidates
    if len(candidates) > 1:
        # 无编号的相同档位整批重发，逐张消耗同一原消息内的未用目标，不重复核量。
        if separate_legs:
            evidence = ticket.get('evidence_text') or ''
            same = [d for d in candidates if evidence and d.get('evidence_text') == evidence[:200]
                    and d.get('confirmation_stage') == 'broker_ticket']
            if same and len({d.get('source_message_id') for d in same}) == 1:
                return same[0], None
        # 多笔四要素相同时，优先推进待确认的口头/未闭环成交，不让已确认成交上的绑定机构吞掉新一笔。
        stage = ticket.get('confirmation_stage')
        pending = [
            d for d in candidates
            if not _opposite_institution_conflict(d['fields'], ticket, message)
            and (
                (stage in _CHAIN_BROKER_STAGES and not any(c.get('stage') in _CHAIN_BROKER_STAGES for c in _deal_chain(d)))
                or (stage in _CHAIN_ROBOT_STAGES and stage not in [c.get('stage') for c in _deal_chain(d)]
                    and not any(c.get('stage') in _CHAIN_BROKER_STAGES for c in _deal_chain(d)))
            )
        ]
        if len(pending) == 1:
            target = pending[0]
            if not ticket.get('our_direction') and target['fields'].get('our_direction'):
                ticket['our_direction'] = target['fields']['our_direction']
                _map_ticket_parties(ticket, extract_identity_profile(message, state))
            return target, None
        if len(pending) > 1:
            candidates = pending
        identified = [
            d for d in candidates if _bound_institution(d['fields'], message) and _ticket_institution(ticket)
            and not _opposite_institution_conflict(d['fields'], ticket, message)
        ]
        if len(identified) == 1:
            return identified[0], None
        return None, 'DEAL_AMEND_TARGET_CONFLICT'
    if not candidates:
        return None, 'DEAL_AGREEMENT_REUSED' if numbered else None
    target = candidates[0]
    if not ticket.get('our_direction') and target['fields'].get('our_direction'):
        ticket['our_direction'] = target['fields']['our_direction']
        _map_ticket_parties(ticket, extract_identity_profile(message, state))
    return target, None


def _same_own_product_number(fields: dict, ticket: dict) -> bool:
    """只比较本方产品末尾的完整期号，不能按数字子串或对手产品归并。"""
    a = fields.get('counterparty_account_raw')
    b = ticket.get('counterparty_account_raw')
    if a and b and _norm_compare_text(a) != _norm_compare_text(b):
        return False
    if len(fields.get('account_allocations') or []) > 1:
        return False
    def number(item):
        name = _norm_compare_text(item.get('our_account_raw'))
        match = re.search(r'(\d+|[零〇一二三四五六七八九十百千]+)号[)】]?\Z', name)
        return match[1] if match else None
    old = number(fields)
    return bool(old and old == number(ticket))


def _ticket_terms_match(state: dict, deal: dict, ticket: dict, message: dict, *,
                        compare_products=True, compare_settlement=True, compare_volume=True) -> bool:
    """确认与撤回共用同一组明示条件。缺失字段可以补全，冲突字段不能互相覆盖。"""
    fields = deal['fields']
    if (_agreement_conflict(fields, ticket) or not _ticket_identity_matches(fields, ticket)
            or compare_volume and not _num_close(fields.get('volume_wan'), ticket.get('volume_wan'))):
        return False
    # 兼容没有显式来源标记的老口头成交。姓名可补，已给定的交易机构不可覆盖。
    if ('counterparty_from_session' not in fields and deal.get('confirmation_stage') == 'oral_done'
            and _norm_cp_name(fields.get('counterparty_name')) == _norm_cp_name(message.get('counterparty_name'))):
        fields = dict(fields, counterparty_from_session=True)
    if _opposite_institution_conflict(fields, ticket, message):
        return False
    if compare_products and _ticket_product_conflict(fields, ticket):
        return False
    return not compare_settlement or not _settlement_conflict(
        _norm_settlement_key(fields.get('settlement_raw') or fields.get('clearing_time'), _deal_message_time(state, deal)),
        _norm_settlement_key(ticket.get('settlement_raw') or ticket.get('clearing_time'), message.get('message_time')),
    )


def _valid_trade_size(quantity):
    """仅校验本笔数量的合法性，不能使用历史询价量限制改量或确认单。"""
    return (type(quantity) in (int, float, Decimal) and Decimal(str(quantity)).is_finite()
            and quantity > 0)


def _withdraw_matched_before_cancel(state, orders, mid, deal_results):
    """按选定询价撤销其关联的待确认记录。"""
    ids = {q['inquiry_id'] for q in orders}
    linked = [d for d in state.get('deals', ()) if d.get('inquiry_id') in ids and d.get('status') == 'matched']
    for deal in linked:
        _withdraw_deal(state, deal, mid, None)
        if deal_results is not None and deal['status'] == 'withdrawn':
            deal_results.append(copy.deepcopy(deal))
    return True


def _withdraw_deal(state: dict, deal: dict, mid: str, targets: list[str] | None) -> None:
    """只撤当前成交编号，不能重新激活原询价或其他同券报价。"""
    if deal.get('status') in ('withdrawn', 'cancelled'):
        return
    deal.update(status='withdrawn', withdrawn_message_id=mid, updated_message_id=mid,
                counts_as_deal=False, version=int(deal.get('version') or 1) + 1)
    if state.get('pending_deal_amend_id') == deal['deal_id']:
        state.pop('pending_deal_amend_id')
    _link_message_entity(state, mid, deal['deal_id'])
    inq = _restore_booked_inquiry(state, deal.get('inquiry_id'))
    if not inq:
        return
    _sync_closed_size(inq, deal, mid)
    if not _deal_on_message_day(state, deal, (state.get('sources') or {}).get(mid) or {}):
        inq['status'] = 'expired'
    if not _inquiry_has_deal(state, inq):
        # 撤销不重新打开旧询价。
        inq['last_trade_withdrawn'] = mid
        inq.pop('pending_partial',None)
    if targets is not None and inq.get('updated_message_id') != mid:
        targets.append(inq['inquiry_id'])
        _link_message_entity(state, mid, inq['inquiry_id'])
        inq['updated_message_id'] = mid
        inq['version'] += 1


def _first_sized_confirmation(state, ticket, message, *, reserved=(), separate_legs=False):
    """原口头单根本没报量时，仅按唯一在账的同券同向同价目标补首次正式数量。"""
    if (ticket.get('confirmation_stage') not in _CHAIN_BROKER_STAGES
            or not ticket.get('volume_wan') or not ticket.get('buyer_raw') or not ticket.get('seller_raw')
            or ticket.get('our_direction') not in ('bid', 'ofr') or ticket.get('amend_only')
            or message.get('conversation_type') == 'group'):
        return None
    ref = _build_reference_context(state, message)
    refs = _lot_reference_ids(message, ref)
    if ref.get('diverged') or (ref.get('has_reference') and not refs):
        return None
    candidates = []
    for deal in _live_deals(state):
        old = deal['fields']
        if (deal['deal_id'] in reserved or deal.get('status') != 'matched'
                or deal.get('confirmation_stage') != 'oral_done' or old.get('volume_wan') is not None
                or _different_trade_sender(state, deal, message)
                or deal.get('credited_volume_wan') or old.get('our_direction') != ticket['our_direction']
                or not _deal_on_message_day(state, deal, message)
                or (refs and deal.get('inquiry_id') not in refs)
                or (separate_legs and not (old.get('agreement_no') and old['agreement_no'] == ticket.get('agreement_no')))):
            continue
        inq = _inquiry_by_id(state, deal.get('inquiry_id'))
        if (not inq or inq.get('status') != 'matched' or not inq.get('deal_locked')
                or not _ticket_party_fits_inquiry(inq, ticket, message)
                or not _amendment_name_matches(old, ticket)
                or _new_inquiry_since_deal(state, deal, ticket)):
            continue
        # 仅在临时副本中补上唯一缺失的量，其余价格、机构、产品、清算和约定号全部按原规则核对。
        filled = dict(deal, fields=dict(old, volume_wan=ticket['volume_wan']))
        if _ticket_terms_match(state, filled, ticket, message):
            candidates.append(deal)
    numbered = [d for d in candidates if ticket.get('agreement_no') and d['fields'].get('agreement_no') == ticket['agreement_no']]
    choices = numbered or candidates
    return choices[0] if len(choices) == 1 else None


def _confirm_chain_target(state: dict, deal_dict: dict, message: dict | None = None,
                          *, target: dict | None = None, product_conflicts=None,
                          allow_same_number: bool | None = None) -> dict | None:
    """只负责推进确认阶段。已经定位的同笔回单若仅改户、改清算，走要素修改分支。"""
    stage = deal_dict.get('confirmation_stage')
    if stage not in _CHAIN_ROBOT_STAGES + _CHAIN_BROKER_STAGES:
        return None
    v = deal_dict.get('volume_wan')
    if v is None or not any(deal_dict.get(k) is not None for k in ('yield_pct', 'net_price', 'full_price')):
        return None
    refs = _lot_reference_ids(message, _build_reference_context(state, message)) if message and target is None else set()
    matching_number = []
    can_match_number = (target is None) if allow_same_number is None else allow_same_number
    for deal in ([target] if target is not None else reversed(_live_deals(state))):
        if message and not _deal_on_message_day(state, deal, message) and _reply_targets_deal(state, message) is not deal:
            continue
        if refs and not _lot_is_referenced(deal, refs):
            continue
        # 先核对锁定项与产品。清算同时变化不能让冲突单绕过下方产品门槛。
        product_conflict = _ticket_product_conflict(deal['fields'], deal_dict)
        if not deal_dict.get('our_direction') or not _ticket_terms_match(
                state, deal, deal_dict, message or {}, compare_products=False, compare_settlement=not product_conflict):
            continue
        if target is None and not refs and (_new_inquiry_since_deal(state, deal, deal_dict)
                or (message and deal.get('status') == 'matched' and _different_trade_sender(state, deal, message))):
            continue
        stages = [c.get('stage') for c in _deal_chain(deal)]
        if target is not None and (stage in stages or any(s in _CHAIN_BROKER_STAGES for s in stages)):
            continue
        if stage in _CHAIN_BROKER_STAGES and any(s in _CHAIN_BROKER_STAGES for s in stages):
            continue
        if product_conflict:
            # 首张中介确认给出的本方产品全称优先。只有完整条件已匹配且有口头成交时才按尾号确认。
            if (can_match_number and stage == 'broker_ticket' and 'oral_done' in stages
                    and 'summary_ticket' not in stages and _same_own_product_number(deal['fields'], deal_dict)):
                matching_number.append(deal)
            if product_conflicts is not None:
                product_conflicts.append(deal)
            continue
        return deal
    # 完整产品名匹配优先。两个待确认编号都只有相同尾号时不能任意取最近一笔。
    return matching_number[0] if len(matching_number) == 1 else None


def _credit_ticket_inquiry(state, deal, stage, had_fill, mid, target_ids):
    """普通回单与带更正的回单共用一次核量。明确引用的往日成交只更新历史余额。"""
    inq = _restore_booked_inquiry(state, deal.get('inquiry_id'))
    if not inq:
        return
    f, terms = inq['fields'], deal['fields']
    formal = stage in _CHAIN_BROKER_STAGES or had_fill
    size = terms.get('volume_wan')
    if formal and size and not had_fill:
        deal['credited_volume_wan'] = size
        deal.pop('reserved_volume_wan', None)
    inq['closed_deal_id'] = deal['deal_id']
    _close_inquiry_amount(inq, size, formal=formal, stated=bool(deal.get('credited_volume_wan')))
    inq.pop('has_pending_ask', None)
    if terms.get('counterparty_name'):
        f['counterparty_institution_raw'] = terms['counterparty_name']
        f['counterparty_institution_from_session'] = bool(terms.get('counterparty_from_session'))
    if inq.get('updated_message_id') != mid:
        inq['version'] += 1
    inq['updated_message_id'] = mid
    if mid not in inq.setdefault('source_message_ids', []):
        inq['source_message_ids'].append(mid)
    target_ids.append(inq['inquiry_id'])
    _link_message_entity(state, mid, inq['inquiry_id'])


def _absorb_confirmation_ticket(
    state: dict,
    deal: dict,
    deal_dict: dict,
    message: dict,
    deal_results: list[dict],
    current_items: list[dict],
    intents: list[str],
    target_inquiry_ids: list[str],
    attribution_records: list[tuple[str, str]],
    amendment_results: list[dict],
    product_evidence: dict,
) -> None:
    """把确认单并入已有成交。已有量不覆盖，仅对缺量口头单补首张正式回单的量。"""
    mid = message['message_id']
    stage = deal_dict.get('confirmation_stage')
    chain = list(_deal_chain(deal))
    had_fill = any(c.get('stage') in ('broker_ticket', 'summary_ticket') for c in chain)
    chain.append({'stage': stage, 'message_id': mid})
    deal['confirmation_chain'] = chain
    f = deal.setdefault('fields', {})
    before = copy.deepcopy(f)
    initial_volume = f.get('volume_wan') is None and deal_dict.get('volume_wan') is not None
    if initial_volume:
        deal['credited_volume_wan'] = 0.0
        f['volume_wan'] = deal_dict['volume_wan']
        state.setdefault('_deal_amend_allow', []).append(deal['deal_id'])
    if deal_dict.get('volume_parts_wan') and _num_close(f.get('volume_wan'), deal_dict.get('volume_wan')):
        _set_size_parts(f, deal_dict['volume_parts_wan'])
    if product_evidence:
        deal.setdefault('product_evidence', {}).update(product_evidence)
    price_added = _supplement_ticket_prices(f, deal_dict)
    if (deal_dict.get('our_account_raw') and f.get('our_account_raw') != deal_dict['our_account_raw']
            and len(f.get('account_allocations') or []) == 1):
        f['account_allocations'] = [{**f['account_allocations'][0], 'account': deal_dict['our_account_raw']}]
        f['account_allocation_message_id'] = mid
        state.setdefault('_deal_supplement_allow', []).append(deal['deal_id'])
    for k in ('agreement_no', 'counterparty_name', 'seller_raw', 'buyer_raw', 'our_account_raw', 'counterparty_account_raw',
              'tenor_raw', 'broker_raw', 'leg_no'):
        if deal_dict.get(k):
            f[k] = deal_dict[k]
    if deal_dict.get('counterparty_name'):
        f['counterparty_from_session'] = False

    for k in ('bond_code', 'market'):
        if deal_dict.get(k) and not f.get(k):
            f[k] = deal_dict[k]
    clearing = deal_dict.get('settlement_raw') or deal_dict.get('clearing_time')
    if clearing:
        f['settlement_raw'] = clearing
        f['clearing_time'] = clearing
        enrich_delivery_date_fields(f, message.get('message_time'))
    ex_f = deal_dict.get('exercise_flag')
    if ex_f:
        f['exercise_flag'] = ex_f
        f['exercise_type'] = ex_f
        f['is_exercise'] = True if ex_f == '行权' else (False if ex_f == '到期' else None)
    f['confirmation_stage'] = stage
    deal['confirmation_stage'] = stage
    deal['status'] = 'confirmed'
    deal['version'] = int(deal.get('version') or 1) + 1
    deal['updated_message_id'] = mid
    state.setdefault('_deal_confirm_allow', []).append(deal.get('deal_id'))
    # 单纯进入下一确认阶段（包括等价清算日期的重述）不生成改成交事件。
    if initial_volume or price_added or any(before.get(k) != f.get(k) and f.get(k) for k in ('our_account_raw', 'counterparty_account_raw')):
        _record_amendment(
            state, amendment_results, target_type='deal', entity=deal, before_fields=before, after_fields=f,
            attribution_level='L1_EXPLICIT_BOND', raw_tokens={}, message_id=mid,
        )

    _credit_ticket_inquiry(state, deal, stage, had_fill, mid, target_inquiry_ids)
    if _deal_on_message_day(state, deal, message):
        _set_focus(state, None)
        state['last_closed_inquiry_id'] = deal.get('inquiry_id') or state.get('last_closed_inquiry_id')
        state['last_closed_deal_id'] = deal.get('deal_id')
        state['last_closed_turn_seq'] = state.get('turn_seq', 0)
        state['last_closed_stage'] = stage
    deal_results.append(copy.deepcopy(deal))
    current_items.append(copy.deepcopy(deal))
    _link_message_entity(state, mid, deal['deal_id'])
    tag = 'MATCH_CONFIRM' if stage in _CHAIN_ROBOT_STAGES else 'DEAL_REPORT'
    if tag not in intents:
        intents.append(tag)
    attribution_records.append((
        'L1_EXPLICIT_BOND',
        (f"成交 {deal['deal_id']} 由首张正式回单补齐数量，沿用原编号" if initial_volume
         else f"确认链：{stage} 与成交 {deal['deal_id']} 的债券、方向、价格、量一致，确认同一笔成交，不新开成交编号"),
    ))


def _supplement_ticket_prices(fields: dict, ticket: dict) -> bool:
    if not _same_ticket_prices(fields, ticket):
        return False
    additions = {k: ticket[k] for k in _OFFER_PRICE_KEYS if fields.get(k) is None and ticket.get(k) is not None}
    fields.update(additions)
    return bool(additions)


def _summary_receipts(state, ticket, message):
    """汇总行只能核对同日同批、同券同向同价的完整分笔集合，不能跨消息凑量。"""
    if (not ticket.get('our_direction') or not ticket.get('volume_wan')
            or message.get('target_quote_id') or _build_reference_context(state, message)['has_reference']):
        return []
    groups = {}
    for deal in _live_deals(state):
        fields = deal['fields']
        if (deal.get('confirmation_stage') != 'broker_ticket' or not _deal_on_message_day(state, deal, message)
                or not fields.get('volume_wan') or not _ticket_identity_matches(fields, ticket)
                or not _amendment_name_matches(fields, ticket)):
            continue
        source = _deal_chain(deal)[-1].get('message_id') or deal.get('source_message_id')
        if source:
            groups.setdefault(source, []).append(deal)
    if len(groups) == 1:
        group = next(iter(groups.values()))
        if len(group) > 1 and sum(Decimal(str(d['fields']['volume_wan'])) for d in group) == Decimal(str(ticket['volume_wan'])):
            return group
    return []


def _ticket_groups_at_start(state, message, legs, *, supplement_rows=()):
    """同条回单逐腿对照入轮时的询价，不让先到的腿决定后到的腿是否能匹配。"""
    if len(legs) < 2 or message.get('conversation_type') == 'group':
        return []
    ref = _build_reference_context(state, message)
    refs = _lot_reference_ids(message, ref)
    if ref.get('diverged') or (ref.get('has_reference') and not refs):
        return []
    provisional = {}
    active = []
    for order in state['inquiries']:
        if (not _inquiry_on_message_day(state, order, message) or order.get('source_withdrawn')
                or order.get('status') not in ('inquiring', 'negotiating', 'matched')
                or order['fields'].get('our_direction_source') == 'default_bid'
                or refs and not _lot_is_referenced(order, refs)):
            continue
        if _is_focus_closed(state, order):
            # 唯一例外是未报明量的口头总单。正式单必须在这一条消息中完整说明它。
            old = _deal_for_inquiry(state, order)
            if (not old or old.get('status') != 'matched' or old.get('confirmation_stage') != 'oral_done'
                    or not old.get('reserved_volume_wan') or old.get('credited_volume_wan')
                    or old.get('volume_revision_message_id') or not _deal_on_message_day(state, old, message)
                    or _different_trade_sender(state, old, message)):
                continue
            provisional[order['inquiry_id']] = old
        active.append(order)
    groups = {}
    for n, leg in legs.items():
        if n in supplement_rows:
            continue
        if _same_trade_target(state, leg, message)[0] is not None:
            continue
        side = leg.get('our_direction')
        if side not in ('bid','ofr') or not _valid_trade_size(leg.get('volume_wan')):
            continue
        prices = tuple(leg.get(key) for key in _OFFER_PRICE_KEYS)
        if not any(p is not None for p in prices):
            continue
        matches = [o for o in active if o['fields'].get('our_direction') == side
                   and _deal_bond_same(o['fields'], leg, complete_inquiry=True)
                   and _ticket_inquiry_price_matches(o['fields'], prices)
                   and _ticket_party_fits_inquiry(o, leg, message)]
        if len(matches) == 1:
            order = matches[0]
            groups.setdefault(order['inquiry_id'], (order, []))[1].append(n)
    result = []
    for iid, (order, indexes) in groups.items():
        deduped = []
        for n in indexes:
            leg_n = legs[n]
            if any(
                legs[m].get('agreement_no') and legs[m].get('agreement_no') == leg_n.get('agreement_no')
                and _num_close(legs[m].get('volume_wan'), leg_n.get('volume_wan'))
                and not _opposite_institution_conflict(legs[m], leg_n, message)
                and not _ticket_product_conflict(legs[m], leg_n)
                for m in deduped
            ):
                continue
            deduped.append(n)
        indexes = deduped
        if len(indexes) < 2:
            continue
        first = legs[indexes[0]]
        if not all(_ticket_identity_matches(first, legs[n]) for n in indexes):
            continue
        total = float(sum(Decimal(str(legs[n]['volume_wan'])) for n in indexes))
        original = provisional.get(iid)
        if original:
            f = original['fields']
            if (not _num_close(total, f.get('volume_wan')) or f.get('agreement_no')
                    or any(legs[n].get('agreement_no') or not _ticket_terms_match(
                        state, original, legs[n], message, compare_volume=False) for n in indexes)):
                continue
        result.append((order, indexes, total, original, _proposal_snapshot(order['fields'])))
    return result


def _confirm_ticket_groups(state, message, groups, created, targets):
    """同一条消息内合计仅用于展示和辨认口头总单。每张单有独立编号，之后各改各的。"""
    mid = message['message_id']
    for order, indexes, total, original, snapshot in groups:
        rows = [created.get(n) for n in indexes]
        iid = order['inquiry_id']
        valid_rows = [
            d for d in rows
            if d and d.get('source_message_id') == mid and d.get('inquiry_id') in (None, iid)
            and d.get('confirmation_stage') == 'broker_ticket'
        ]
        seen_ids = set()
        unique_deals = []
        for d in valid_rows:
            did = d['deal_id']
            if did not in seen_ids:
                seen_ids.add(did)
                unique_deals.append(d)
        if len(valid_rows) != len(rows) or len(unique_deals) != len(rows):
            if (not original and len(unique_deals) >= 1 and not _is_focus_closed(state, order)
                    and all(d.get('inquiry_id') in (None, iid) for d in unique_deals)
                    and all(d is None or d in unique_deals for d in rows)):
                sole = unique_deals[0]
                sf = sole['fields']
                of = order['fields']
                clean_code = split_code_market(sf['bond_code'])[0] if sf.get('bond_code') else None
                if clean_code and not of.get('bond_code'):
                    of['bond_code'] = clean_code
                    if sf.get('bond_name'):
                        of['bond_name'] = sf['bond_name']
                if clean_code and not of.get('market'):
                    of['market'] = sf.get('market') or split_code_market(sf['bond_code'])[1]
                if sf.get('broker_raw') and not of.get('broker_raw'):
                    of['broker_raw'] = sf['broker_raw']
                if sf.get('counterparty_name') and not sf.get('counterparty_from_session'):
                    of['counterparty_institution_raw'] = sf['counterparty_name']
                    of['counterparty_institution_from_session'] = False
                if len(unique_deals) == 1:
                    order['closed_deal_id'] = sole['deal_id']
                    closed_qty = sf['volume_wan']
                else:
                    order.pop('closed_deal_id', None)
                    order['closed_deal_ids'] = [d['deal_id'] for d in unique_deals]
                    closed_qty = float(sum(Decimal(str(d['fields']['volume_wan'])) for d in unique_deals))
                _close_inquiry_amount(order, closed_qty, formal=True, stated=True)
                order.pop('has_pending_ask', None)
                if order.get('updated_message_id') != mid:
                    order['version'] += 1
                    order['updated_message_id'] = mid
                    if mid not in order['source_message_ids']:
                        order['source_message_ids'].append(mid)
                if iid not in targets:
                    targets.append(iid)
                _link_message_entity(state, mid, iid)
                state['last_closed_deal_id'] = sole['deal_id']
                state['last_closed_inquiry_id'] = iid
                state['last_closed_turn_seq'] = state['turn_seq']
                state['last_closed_stage'] = 'broker_ticket'
                _set_focus(state, None)
            continue
        ids = [d['deal_id'] for d in rows]
        if original:
            original.update(status='allocated', counts_as_deal=False, allocated_to_deal_ids=ids,
                            version=original.get('version', 1)+1, updated_message_id=mid)
            original.pop('reserved_volume_wan', None)
            state.setdefault('_deal_confirm_allow', []).append(original['deal_id'])
        for d in rows:
            d.update(inquiry_id=iid, credited_volume_wan=d['fields']['volume_wan'],
                     proposal_before_confirmation=snapshot)
            if original:
                d['provisional_deal_id'] = original['deal_id']
        order.pop('closed_deal_id', None)
        order['closed_deal_ids'] = ids
        _close_inquiry_amount(order, total, formal=True, stated=True)
        order.pop('has_pending_ask', None)
        if order.get('updated_message_id') != mid:
            order['version'] += 1
            order['updated_message_id'] = mid
            order['source_message_ids'].append(mid)
        if iid not in targets:
            targets.append(iid)
        _link_message_entity(state, mid, iid)
        # 整组没有一个可以由无指向应答选取的末笔。
        state['last_closed_deal_id'] = None
        state['last_closed_inquiry_id'] = iid
        state['last_closed_turn_seq'] = state['turn_seq']
        state['last_closed_stage'] = 'broker_ticket'
        _set_focus(state, None)


def _ingest_deal_ticket(
    state: dict,
    deal_dict: dict,
    message: dict,
    deal_results: list[dict],
    current_items: list[dict],
    intents: list[str],
    target_inquiry_ids: list[str],
    attribution_records: list[tuple[str, str]],
    amendment_results: list[dict],
    issues: list[dict],
    *, ticket_start=0, ticket_end=None, separate_legs=False, supplement=False, reserved=(), group_order=None,
) -> None:
    """先识别同笔回执。独立新单只关联同券、同方向、同价的在谈目标。"""
    mid = message['message_id']
    profile = extract_identity_profile(message, state)
    if deal_dict.get('direction_conflict'):
        # 身份冲突不允许按焦点或历史价量补方向，也不能把未核实的一笔计入询价。
        issues.append({'message_id': mid, 'code': 'DEAL_DIRECTION_UNRESOLVED', 'source': 'deal_terms',
                       'reason': '单据的机构和联系人归属冲突，未绑定询价或核销成交量'})
        attribution_records.append(('UNRESOLVED', '本方买卖方向证据冲突'))
        return
    _map_ticket_parties(deal_dict, profile)
    volume = deal_dict.get('volume_wan')
    if volume is not None and volume <= 0:
        issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
        return
    if deal_dict.get('confirmation_stage') == 'summary_ticket':
        covered = _summary_receipts(state, deal_dict, message)
        if covered:
            for original in covered:
                did = original['deal_id']
                _link_message_entity(state, mid, did)
                state['sources'][mid].setdefault('receipt_ids', {})[did] = original['fields'].get('leg_no')
            if 'ACK' not in intents:
                intents.append('ACK')
            attribution_records.append(('L1_EXPLICIT_BOND', f'汇总量与同一批 {len(covered)} 张成交回执合计相符，不再核量'))
            return
    amend_target, conflict = _ticket_amend_target(
        state, message, deal_dict, separate_legs=separate_legs, reserved=reserved,
    )
    explicit = amend_target is not None
    receipt_issue = None
    independent = not explicit and not conflict and _independent_ticket(state, deal_dict, message)
    if independent:
        number = deal_dict.get('agreement_no')
        if number and any(d['fields'].get('agreement_no') == number and _deal_on_message_day(state, d, message)
                          for d in _live_deals(state)):
            receipt_issue = 'DEAL_AGREEMENT_REUSED'
    elif not amend_target and not conflict:
        if separate_legs and _reply_deals(state, message):
            # 仅为本行解除属于另一张回单的引用，保留新单自己的当日询价匹配和约定号检查。
            message = {k: v for k, v in message.items() if k not in (
                'reply_to_message_id', 'reply_reference', 'reply_snapshot', 'reply_context', 'target_quote_id'
            )}
        amend_target, receipt_issue = _same_trade_target(
            state, deal_dict, message, separate_legs=separate_legs, supplement=supplement, reserved=reserved,
        )
        conflict = receipt_issue == 'DEAL_AMEND_TARGET_CONFLICT'
    product_evidence = _deal_products(
        message, deal_dict, amend_target, issues, start=ticket_start, end=ticket_end,
    ) if deal_dict.get('our_direction') in ('bid', 'ofr') else {}
    if amend_target is not None:
        original = amend_target['fields']
        if _opposite_institution_conflict(original, deal_dict, message):
            issues.append({'message_id': mid, 'code': 'DEAL_COUNTERPARTY_CONFLICT',
                           'target_ref': amend_target['deal_id'], 'source': 'deal_terms',
                           'reason': '交易对手机构与原成交冲突，保留原成交待核'})
            attribution_records.append(('UNRESOLVED', '同一成交不能变更会话交易机构'))
            return
        if (len(original.get('account_allocations') or []) > 1 and deal_dict.get('our_account_raw')
                and original.get('our_account_raw') != deal_dict['our_account_raw']):
            conflict = True
        if (len(original.get('counterparty_account_allocations') or []) > 1 and deal_dict.get('counterparty_account_raw')
                and original.get('counterparty_account_raw') != deal_dict['counterparty_account_raw']):
            conflict = True
        # 只补户名时保留机构。后续的占位和缺项均不能清掉已有的产品。
        if _ticket_institution(original) and deal_dict.get('counterparty_name'):
            deal_dict['counterparty_name'] = original['counterparty_name']
        if original.get('our_direction') in ('bid', 'ofr'):
            for side, key in (('bid', 'buyer_raw'), ('ofr', 'seller_raw')):
                account = 'our_account_raw' if original['our_direction'] == side else 'counterparty_account_raw'
                if (original.get(account) and not deal_dict.get(account)
                        or deal_dict.get(key) in ('【】', '待定', '待补') and original.get(key)):
                    deal_dict.pop(key, None)
    if conflict:
        issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
        attribution_records.append(('UNRESOLVED', '改成交的目标不唯一或券价方向冲突，保留原成交'))
        if 'CHAT' not in intents:
            intents.append('CHAT')
        return
    if not deal_dict.get('our_direction') and deal_dict.get('buyer_raw') and deal_dict.get('seller_raw'):
        # 双方名称都是未登记产品时，可由唯一匹配的口头成交或机器人确认单提供本方方向。
        prior = [amend_target] if amend_target else [
            d for d in _live_deals(state)
            if d.get('confirmation_stage') in ('oral_done', *_CHAIN_ROBOT_STAGES)
            and _deal_on_message_day(state, d, message)
            and _ticket_terms_match(state, d, deal_dict, message)
        ]
        if len(prior) == 1 and prior[0]['fields'].get('our_direction') in ('bid', 'ofr'):
            side = prior[0]['fields']['our_direction']
            projected = dict(deal_dict, our_direction=side)
            _map_ticket_parties(projected, profile)
            if amend_target or _ticket_terms_match(state, prior[0], projected, message):
                deal_dict = projected
                product_evidence = _deal_products(
                    message, deal_dict, prior[0], issues, start=ticket_start, end=ticket_end,
                )
    # 引用只限缩候选。未改要素的首张确认单仍须补齐确认链和已成交量。
    product_conflicts = []
    chain_target = None if receipt_issue or independent else _confirm_chain_target(
        state, deal_dict, message, target=amend_target, product_conflicts=product_conflicts,
        allow_same_number=not explicit,
    )
    if not (independent or chain_target or amend_target or product_conflicts) and receipt_issue in (None, 'DEAL_AGREEMENT_REUSED'):
        chain_target = _first_sized_confirmation(
            state, deal_dict, message, reserved=reserved, separate_legs=separate_legs,
        )
        if (chain_target and receipt_issue == 'DEAL_AGREEMENT_REUSED'
                and chain_target['fields'].get('agreement_no') != deal_dict.get('agreement_no')):
            # 约定号已被另一笔占用时，不能借首次给量把同号写到别的口头单上。
            chain_target = None
    if volume is not None and (chain_target or amend_target) and not _valid_trade_size(volume):
        issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
        return
    if chain_target is not None:
        state.pop('pending_deal_amend_id', None)
        _absorb_confirmation_ticket(
            state, chain_target, deal_dict, message, deal_results, current_items, intents, target_inquiry_ids, attribution_records,
            amendment_results, product_evidence,
        )
        return
    # 未显式更正且无共同约定号的 oral_done → broker_ticket 产品名冲突时，不覆写原口头产品，转入分笔并报 DEAL_PRODUCT_CONFLICT。
    if (amend_target is not None and product_conflicts and not explicit
            and amend_target in product_conflicts
            and not (amend_target['fields'].get('agreement_no') and deal_dict.get('agreement_no'))):
        amend_target = None
    if amend_target is not None:
        ticket_stage = deal_dict.get('confirmation_stage')
        if deal_dict.get('amend_only'):
            ticket_stage = None
        stage_rank = {'oral_done': 1, 'first_confirm': 2, 'double_confirm': 2, 'robot_confirm': 2, 'broker_ticket': 3}
        cur_stage = amend_target.get('confirmation_stage') or (amend_target.get('fields') or {}).get('confirmation_stage')
        cur_chain = list(_deal_chain(amend_target))
        had_fill = any(c.get('stage') in ('broker_ticket', 'summary_ticket') for c in cur_chain)
        should_promote = bool(
            ticket_stage in (_CHAIN_ROBOT_STAGES + _CHAIN_BROKER_STAGES)
            and (
                stage_rank.get(ticket_stage, 0) > stage_rank.get(cur_stage or '', 0)
                or (ticket_stage in _CHAIN_BROKER_STAGES and not any(c.get('stage') in _CHAIN_BROKER_STAGES for c in cur_chain))
            )
        )
        changed = _apply_deal_amendment(
            state,
            amend_target,
            message,
            amendment_results,
            volume_wan=deal_dict.get('volume_wan'),
            volume_parts_wan=deal_dict.get('volume_parts_wan'),
            settlement_raw=deal_dict.get('settlement_raw'),
            exercise_flag=deal_dict.get('exercise_flag'),
            counterparty_name=deal_dict.get('counterparty_name'),
            seller_raw=deal_dict.get('seller_raw'),
            buyer_raw=deal_dict.get('buyer_raw'),
            our_account_raw=deal_dict.get('our_account_raw'),
            counterparty_account_raw=deal_dict.get('counterparty_account_raw'),
            agreement_no=deal_dict.get('agreement_no'),
            confirmation_ticket=deal_dict if ticket_stage and not should_promote else None,
            product_evidence=product_evidence,
            attribution_level='L2_REPLY_REFERENCE' if explicit else 'L1_EXPLICIT_BOND',
        )
        if not changed and not should_promote:
            if ticket_stage:
                _link_message_entity(state, mid, amend_target['deal_id'])
                if not any(i.get('code') == 'DEAL_PRODUCT_AMBIGUOUS' and i.get('target_ref') == amend_target['deal_id']
                           for i in issues):
                    _confirm_deal_revision(state, amend_target, mid, product_evidence)
                    if mid not in (amend_target.get('source_message_id'), amend_target.get('updated_message_id')):
                        # 仅记录本轮回执所确认的原成交，不作为新增、修改或核量事件。
                        state['sources'][mid].setdefault('receipt_ids', {})[amend_target['deal_id']] = deal_dict.get('leg_no')
                attribution_records.append(('L1_EXPLICIT_BOND', '相同成交回执已登记，本轮不重复核量'))
                if 'ACK' not in intents:
                    intents.append('ACK')
            return
        if should_promote:
            # RULE-P1-2：改成交同时携带更高级确认单（broker_ticket / robot_confirm）时，
            # 推进 oral_done -> confirmed/broker_ticket、追加确认链并核销询价已成交量，避免后续重复成交单被再次吸收。
            state.pop('pending_deal_amend_id', None)
            cur_chain.append({'stage': ticket_stage, 'message_id': mid})
            amend_target['confirmation_chain'] = cur_chain
            af = amend_target.setdefault('fields', {})
            _supplement_ticket_prices(af, deal_dict)
            for k in ('tenor_raw', 'broker_raw', 'leg_no'):
                if deal_dict.get(k):
                    af[k] = deal_dict[k]
            for k in ('bond_code', 'market'):
                if deal_dict.get(k) and not af.get(k):
                    af[k] = deal_dict[k]
            af['confirmation_stage'] = ticket_stage
            amend_target['confirmation_stage'] = ticket_stage
            amend_target['status'] = 'confirmed'
            if not changed:
                amend_target['version'] = int(amend_target.get('version') or 1) + 1
                amend_target['updated_message_id'] = mid
                _link_message_entity(state, mid, amend_target['deal_id'])
            state.setdefault('_deal_confirm_allow', []).append(amend_target.get('deal_id'))
            if _deal_on_message_day(state, amend_target, message):
                state['last_closed_stage'] = ticket_stage
            _credit_ticket_inquiry(state, amend_target, ticket_stage, had_fill, mid, target_inquiry_ids)
        deal_results.append(copy.deepcopy(amend_target))
        current_items.append(copy.deepcopy(amend_target))
        _link_message_entity(state, mid, amend_target['deal_id'])
        if 'DEAL_AMEND' not in intents:
            intents.append('DEAL_AMEND')
        attribution_records.append((
            'L2_REPLY_REFERENCE',
            f"沿用成交 {amend_target['deal_id']}，同步本轮修改的要素与询价核销量",
        ))
        return
    deal_id = _alloc_id(state, 'deal', 'sd')
    if receipt_issue == 'DEAL_AGREEMENT_REUSED':
        issues.append({
            'message_id': mid, 'deal_id': deal_id, 'target_ref': deal_id, 'source': 'deal_terms',
            'code': receipt_issue, 'reason': '约定号重复，完整单据的债券、方向、价格或数量不同，已另开成交编号',
        })
    elif receipt_issue == 'DEAL_COUNTERPARTY_CONFLICT':
        issues.append({
            'message_id': mid, 'deal_id': deal_id, 'target_ref': deal_id, 'source': 'deal_terms',
            'code': receipt_issue, 'reason': '同要素回执的交易机构不同，已独立保留，需核对会话与交易主体',
        })
    if product_conflicts:
        issues.append({
            'message_id': mid, 'code': 'DEAL_PRODUCT_CONFLICT', 'source': 'deal_terms',
            'target_ref': deal_id, 'related_deal_ids': [d['deal_id'] for d in product_conflicts],
            'reason': '与已有成交的产品名不一致，已分别保留，请核对成交编号和户名',
        })
    deal_code_clean = split_code_market(deal_dict['bond_code'])[0] if deal_dict.get('bond_code') else None
    deal_name_norm = _norm_deal_bond_name(deal_dict.get('bond_name'))

    matched_inq = None
    attr_lvl, attr_rsn = 'NEW_ENTITY', '独立成交明细接入'
    # 同笔回单已在上面合并。独立新单只能找仍在谈的询价，不能复用已成交的父单。
    same_bond = [i for i in state['inquiries'] if _inquiry_on_message_day(state, i, message)
                 and _deal_bond_same(i['fields'], deal_dict, complete_inquiry=True)]
    # 产品不一致时，新单不得核销另一户的询价量。
    excluded = {d.get('inquiry_id') for d in product_conflicts if d.get('inquiry_id')}
    for d in _live_deals(state):
        if independent or (d.get('status') == 'matched' and _different_trade_sender(state, d, message)):
            excluded.add(d.get('inquiry_id'))
    if receipt_issue == 'DEAL_COUNTERPARTY_CONFLICT':
        excluded.update(i.get('inquiry_id') for i in same_bond)
    available = [i for i in same_bond if not _is_focus_closed(state, i) and i.get('inquiry_id') not in excluded]
    candidates = [i for i in available if _ticket_party_fits_inquiry(i, deal_dict, message)]
    refs = _lot_reference_ids(message, _build_reference_context(state, message))
    prices = (deal_dict.get('yield_pct'), deal_dict.get('net_price'), deal_dict.get('full_price'))
    matched_inq = _inquiry_lot(candidates, refs, deal_dict.get('our_direction'), prices, volume, ticket=True)
    if not matched_inq and not (refs or receipt_issue or product_conflicts):
        matched_inq = _confirmed_receipt_target(state, candidates, deal_dict, message) if len(available) == 1 else None
        if matched_inq:
            matched_inq['fields'].update({k: deal_dict.get(k) for k in _OFFER_PRICE_KEYS})
            matched_inq['fields'].update(volume_wan=volume, our_price_form=deal_dict.get('price_form') or (
                '收益率' if prices[0] is not None else '净价' if prices[1] is not None else '全价'))
            matched_inq['receipt_terms_message_id'] = mid
    # 只有其他条件足以定位的询价才报告主体冲突，不能给同券、另一方向的报价附加警示。
    if (matched_inq is None and len(candidates) < len(available) and _dialog_institution(message)
            and _inquiry_lot(available, refs, deal_dict.get('our_direction'), prices, volume, ticket=True)):
        issues.append({
            'message_id': mid, 'deal_id': deal_id, 'target_ref': deal_id, 'source': 'deal_terms',
            'code': 'DEAL_COUNTERPARTY_CONFLICT', 'reason': '交易机构与原询价不一致，已独立保留，未核销原询价',
        })
    if matched_inq is not None:
        attr_lvl = 'L2_REPLY_REFERENCE' if refs else 'L1_EXPLICIT_BOND'
        attr_rsn = f"成交{('券码' if deal_code_clean and matched_inq['fields'].get('bond_code') else '债券简称')}匹配询价单 {matched_inq['inquiry_id']}"
        if matched_inq.get('receipt_terms_message_id') == mid:
            attr_rsn += '，双方已确认，按本日回单补齐价量'
    # S6 保守回退仅允许无券码的唯一目标，机器人确认也不得忽略已知不同券码。
    #    只有候选唯一、询价无券码、状态 matched、去掉两位年份后券名相同、价量方向与成交单完全一致时才挂上，
    #    并用成交单的券码券名回写询价。
    if not same_bond and not refs and matched_inq is None and deal_name_norm and not receipt_issue and not independent:
        fb_cands = _deal_fallback_inquiry_candidates(state, deal_dict, deal_name_norm, _norm_deal_bond_name, message)
        if len(fb_cands) == 1 and _ticket_party_fits_inquiry(fb_cands[0], deal_dict, message):
            matched_inq = fb_cands[0]
            attr_lvl = 'L1_EXPLICIT_BOND'
            attr_rsn = (
                f"成交单券名年份与询价单 {matched_inq['inquiry_id']} 不同，但去年份后券名、价、量、方向完全一致且候选唯一，"
                f"按成交单券码券名回写"
            )

    if (matched_inq and matched_inq['fields'].get('our_direction_source')=='default_bid'
            and deal_dict.get('our_direction') not in ('bid','ofr')):
        # 默认值仅用于展示。没有独立方向证据的单据不能核量或变成成交。
        issues.append({'message_id':mid,'code':'DEAL_DIRECTION_UNRESOLVED','source':'deal_terms'})
        attribution_records.append(('UNRESOLVED','仅有默认方向，未核量'))
        return
    rel_qid = None
    credited = 0.0
    proposal_before = None
    if group_order is not None and (not matched_inq or matched_inq is group_order) and not (receipt_issue or product_conflicts):
        # 只从入轮时的同一个询价取身份。分笔处理完再统一关掉这张询价。
        matched_inq = copy.deepcopy(group_order)
    if matched_inq is not None:
        proposal_before = _proposal_snapshot(matched_inq['fields'])
        fields = matched_inq['fields']
        if deal_code_clean and not fields.get('bond_code'):
            fields['bond_code'] = deal_code_clean
            if deal_dict.get('bond_name'):
                fields['bond_name'] = deal_dict['bond_name']
        if deal_code_clean and not fields.get('market'):
            fields['market'] = deal_dict.get('market') or split_code_market(deal_dict['bond_code'])[1]
        rel_qid = _accepted_quote_id(state,matched_inq,message)
        stage = deal_dict.get('confirmation_stage')
        d_vol = deal_dict.get('volume_wan') or 0.0
        formal = stage in ('broker_ticket', 'summary_ticket')
        credited = d_vol if formal else 0.0
        matched_inq['closed_deal_id'] = deal_id
        _close_inquiry_amount(matched_inq, d_vol, formal=formal, stated=formal)
        matched_inq.pop('has_pending_ask', None)
        if deal_dict.get('broker_raw') and not matched_inq['fields'].get('broker_raw'):
            matched_inq['fields']['broker_raw'] = deal_dict['broker_raw']
        if deal_dict.get('counterparty_name'):
            matched_inq['fields']['counterparty_institution_raw'] = deal_dict['counterparty_name']
            matched_inq['fields']['counterparty_institution_from_session'] = False
        _enrich_inquiry_bid_ofr_highlight(matched_inq)
        matched_inq['version'] += 1
        matched_inq['updated_message_id'] = mid
        if mid not in matched_inq['source_message_ids']:
            matched_inq['source_message_ids'].append(mid)
        _set_focus(state, None)
        state['last_closed_inquiry_id'] = matched_inq['inquiry_id']
        state['last_closed_deal_id'] = deal_id
        state['last_closed_turn_seq'] = state.get('turn_seq', 0)
        state['last_closed_stage'] = deal_dict.get('confirmation_stage')
        target_inquiry_ids.append(matched_inq['inquiry_id'])
        _link_message_entity(state, mid, matched_inq['inquiry_id'])
        attribution_records.append((attr_lvl, attr_rsn))
    elif not same_bond and not refs:
        anc_k = _field_anchor_key(state, deal_dict)
        if anc_k:
            rel_qid = state['bond_anchors'][anc_k].get('last_quote_id')

    # 补齐现券成交要素（行权字段严格只看当前格式化成交要素自身报价中的『行权』字样，绝不从历史锚点猜测或默认赋为『非行权』）
    anc_for_deal = None
    anc_k_deal = _field_anchor_key(state, deal_dict)
    if anc_k_deal:
        anc_for_deal = state['bond_anchors'].get(anc_k_deal)
    inq_f = matched_inq['fields'] if matched_inq else {}
    enriched_deal = {k: v for k, v in deal_dict.items() if k != 'evidence_text'}
    if not enriched_deal.get('bond_name') and inq_f.get('bond_name') and deal_code_clean:
        enriched_deal['bond_name'] = inq_f['bond_name']
    if not enriched_deal.get('tenor_raw'):
        enriched_deal['tenor_raw'] = inq_f.get('tenor_raw') or (anc_for_deal or {}).get('tenor_raw')
    ex_f = enriched_deal.get('exercise_flag')
    enriched_deal['exercise_type'] = ex_f
    enriched_deal['is_exercise'] = True if ex_f == '行权' else (False if ex_f == '到期' else None)
    if not enriched_deal.get('our_direction'):
        enriched_deal['our_direction'] = inq_f.get('our_direction')
    if enriched_deal.get('our_direction') not in ('bid', 'ofr'):
        issues.append({
            'message_id': mid, 'deal_id': deal_id, 'code': 'DEAL_DIRECTION_UNRESOLVED',
            'source': 'deal_terms', 'target_ref': deal_id, 'reason': '本方买卖方向待核',
        })
    _map_ticket_parties(enriched_deal, profile)
    if not product_evidence and enriched_deal.get('our_direction') in ('bid', 'ofr'):
        product_evidence = _deal_products(message, enriched_deal, None, issues, start=ticket_start, end=ticket_end)
    if not enriched_deal.get('our_account_raw') and inq_f.get('our_account_raw'):
        enriched_deal['our_account_raw'] = inq_f['our_account_raw']
    enriched_deal['our_direction_cn'] = (
        '买入(收券)' if enriched_deal.get('our_direction') == 'bid'
        else ('卖出(出券)' if enriched_deal.get('our_direction') == 'ofr' else None)
    )
    p_form, _pv, p_disp = format_deal_price_display(
        enriched_deal.get('yield_pct'),
        net_price=enriched_deal.get('net_price'),
        full_price=enriched_deal.get('full_price'),
        price_form=enriched_deal.get('price_form'),
    )
    enriched_deal['price_form'] = p_form
    enriched_deal['price_display'] = p_disp
    if not enriched_deal.get('clearing_time'):
        enriched_deal['clearing_time'] = enriched_deal.get('settlement_raw') or inq_f.get('settlement_raw')
    if not enriched_deal.get('settlement_raw') and enriched_deal.get('clearing_time'):
        enriched_deal['settlement_raw'] = enriched_deal['clearing_time']
    enrich_delivery_date_fields(enriched_deal, message.get('message_time'))
    if not enriched_deal.get('counterparty_name'):
        enriched_deal['counterparty_name'], enriched_deal['counterparty_from_session'] = (
            _inquiry_counterparty(inq_f, message)
        )

    deal_entity = {
        'deal_id': deal_id,
        'version': 1,
        'inquiry_id': matched_inq['inquiry_id'] if matched_inq else None,
        'credited_volume_wan': credited,
        **({'proposal_before_confirmation': proposal_before} if proposal_before else {}),
        'quote_id': rel_qid,
        'status': 'confirmed',
        'source_message_id': mid,
        'confirmation_stage': deal_dict.get('confirmation_stage'),
        'confirmation_chain': [{'stage': deal_dict.get('confirmation_stage'), 'message_id': mid}],
        **({'product_evidence': product_evidence} if product_evidence else {}),
        'fields': enriched_deal,
        'evidence_text': str(deal_dict.get('evidence_text') or '')[:200],
    }
    state['deals'].append(deal_entity)
    _remember_new_deal(state, deal_entity)
    deal_results.append(copy.deepcopy(deal_entity))
    current_items.append(copy.deepcopy(deal_entity))
    _link_message_entity(state, mid, deal_id)
    _upsert_bond_anchor(
        state,
        bond_code=deal_dict.get('bond_code'),
        market=deal_dict.get('market'),
        bond_name=deal_dict.get('bond_name'),
        tenor_raw=deal_dict.get('tenor_raw'),
        exercise_flag=deal_dict.get('exercise_flag'),
        last_yield_pct=deal_dict.get('yield_pct'),
        message_id=mid,
    )
    tag = 'MATCH_CONFIRM' if deal_dict.get('confirmation_stage') in ('first_confirm', 'double_confirm', 'robot_confirm') else 'DEAL_REPORT'
    if tag not in intents:
        intents.append(tag)


_COUNTER_DIRECTED_TAIL_DECOR_RE = re.compile(r'^[\s~～!！。.,，]*$')


def _deal_fallback_inquiry_candidates(state: dict, deal_dict: dict, deal_name_norm: str, norm_fn, message=None) -> list[dict]:
    """S6：成交单挂询价的保守回退候选。任一条件不满足就不算候选。"""
    def _strip_year(name: str) -> str:
        return re.sub(r'^\d{2}', '', name or '')

    deal_core = _strip_year(deal_name_norm)
    if len(deal_core) < 3 or deal_dict.get('yield_pct') is None or deal_dict.get('volume_wan') is None:
        return []
    deal_dir = deal_dict.get('our_direction')
    cands = []
    for inq in state.get('inquiries') or []:
        if inq.get('status') != 'matched' or _is_focus_closed(state, inq):
            continue
        f = inq.get('fields') or {}
        if f.get('bond_code') or (message and not _inquiry_on_message_day(state, inq, message)):
            continue
        if f.get('market') and deal_dict.get('market') and f['market'] != deal_dict['market']:
            continue
        inq_norm = norm_fn(f.get('bond_name'))
        if not inq_norm or inq_norm == deal_name_norm or _strip_year(inq_norm) != deal_core:
            continue
        if not _ticket_inquiry_price_matches(f, tuple(deal_dict.get(k) for k in _OFFER_PRICE_KEYS)):
            continue
        inq_vol = f.get('volume_wan') if f.get('volume_wan') is not None else f.get('counter_volume_wan')
        if not _num_close(inq_vol, deal_dict.get('volume_wan')) or f.get('filled_volume_wan'):
            continue
        if not deal_dir or deal_dir != f.get('our_direction'):
            continue
        cands.append(inq)
    return cands


def _same_bond_quote_recap(quotes, text):
    """首行无方向复述、次行同券同价且明确足量报盘。只由次行提供实际方向和对手量。"""
    if len(quotes) != 2:
        return False
    lines = [ln.strip() for ln in strip_broker_decor(text).splitlines() if ln.strip()]
    if len(lines) != 2 or not all(BOND_CODE_FULL_RE.search(ln) for ln in lines):
        return False
    first, offer = (q['fields'] for q in quotes)
    return (first.get('side_source') == 'default' and offer.get('side_source') == 'explicit'
            and all(first.get(k) and first[k] == offer.get(k) for k in ('bond_code', 'market', 'bond_name', 'yield_pct'))
            and 0 < (first.get('volume_wan') or 0) <= (offer.get('volume_wan') or 0)
            and not any(first.get(k) for k in ('rating_raw', 'tenor_raw', 'tags', 'has_trailing_phrase', 'market_prices'))
            and not _LOT_ACTION_RE.search(text) and not _detect_direction(lines[0], 'received')[1])


def _is_counter_directed_single_quote(state: dict, message: dict, mq: dict, remaining_utterance: str | None, *, wrapped=False) -> bool:
    """S2：对手发一只券、单边、写明出/卖/要/收且有价有量的单行推券，算定向提议。

    不建单的情形（K2 / RECEIVED_FALSE_INQUIRY 门禁）：我方发的、多券或编号批量、双边斜杠盘口、带估值/票面/评级等行情元数据、
    没有方向词、缺价或缺量、另有口语尾句、行情资料或非确定性提议。
    """
    if (message.get('message_direction') or 'received') != 'received' or message.get('conversation_type') == 'group':
        return False
    if mq.get('side_source') != 'explicit':
        return False
    side = mq.get('quote_side')
    if side not in ('bid', 'ofr'):
        return False
    y = mq.get('bid_yield_pct') if side == 'bid' else mq.get('ofr_yield_pct')
    v = mq.get('bid_volume_wan') if side == 'bid' else mq.get('ofr_volume_wan')
    other = 'ofr' if side == 'bid' else 'bid'
    if (sum(p is not None for p in (y, mq.get('net_price'), mq.get('full_price'))) != 1
            or not v or mq.get(other + '_yield_pct') is not None or mq.get(other + '_volume_wan') is not None
            or other in (mq.get('market_prices') or {}) or mq.get('has_trailing_phrase')):
        return False
    if any(mq.get(k) is not None for k in ('valuation_cnbd', 'valuation_csi', 'coupon_pct', 'rating_raw')):
        return False
    ev = str(message.get('raw_text') or mq.get('evidence_text') or '')
    if len([cell for cell in ev.split('\t') if cell.strip()]) >= 3:
        return False
    if mq.get('bond_name') and re.fullmatch(BOND_STRUCTURED_NAME_PAT, mq['bond_name']):
        ev = ev.replace(mq['bond_name'], ' ', 1)
    # 私聊单券、单边且量价完整的推券可用称呼开头、请示收尾。等待审批的条件句仍被拦截。
    if (re.search(r'老板|老师|请您|麻烦您', ev) and not re.search(r'审批|领导|等|待|先去|回头|如果|只有|只要|通过', ev)):
        ev = re.sub(r'请示[。!！~～\s]*$', '', ev)
    if ('/' in ev or re.search(r'中债|中证|估值|票面|久期|发行量|余额|到期日|行权日|出给|请示|参考|行情|报价表|暗盘|待定|暂不|不出|不收|不卖|不买|不要|你\s*(?:bid|ofr|offer)', ev, re.I)
            or QUESTION_MARKER_RE.search(ev) or CONDITIONAL_RE.search(ev)):
        return False
    if not wrapped and len([ln for ln in str(message.get('raw_text') or '').splitlines() if ln.strip()]) != 1:
        return False
    # 同行两券（两个不同券码）一律不建单，即使解析器只切出一条
    raw_codes = {c.upper() for c in re.findall(r'(?<![0-9A-Za-z])\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?(?![0-9]|\s*元)', str(message.get('raw_text') or ''), re.I)}
    if len({split_code_market(c)[0] for c in raw_codes}) >= 2:
        return False
    if remaining_utterance and not _COUNTER_DIRECTED_TAIL_DECOR_RE.fullmatch(remaining_utterance):
        return False
    if not (mq.get('bond_code') or mq.get('bond_name')):
        return False
    return True


def _open_counter_directed_inquiry(
    state: dict,
    q_entity: dict,
    anchor: dict | None,
    message: dict,
    current_items: list[dict],
    intents: list[str],
    target_inquiry_ids: list[str],
    attribution_records: list[tuple[str, str]],
) -> dict:
    """S2：按 FR-06.1 建单。对手出/卖→我方 bid；对手要/收→我方 ofr。对手价量照写，我方价量为空。"""
    mid = message['message_id']
    qf = q_entity.get('fields') or {}
    side = qf.get('quote_side')
    our_dir = 'bid' if side == 'ofr' else 'ofr'
    c_y = qf.get('ofr_yield_pct') if side == 'ofr' else qf.get('bid_yield_pct')
    c_v = qf.get('ofr_volume_wan') if side == 'ofr' else qf.get('bid_volume_wan')
    counter_form = '净价' if qf.get('net_price') is not None else '全价' if qf.get('full_price') is not None else '收益率'
    inq_id = _alloc_id(state, 'inquiry', 'si')
    inq = {
        'inquiry_id': inq_id,
        'business_quote_id': 'sqi-' + inq_id.split('-', 1)[1],
        'related_quote_ids': [q_entity['quote_id']],
        'version': 1,
        'status': 'negotiating',
        'created_by_our': False,
        'created_message_id': mid,
        'updated_message_id': mid,
        'updated_turn_seq': state.get('turn_seq', 0),
        'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
        'source_message_ids': [mid],
        'counterparty_sender_id': message.get('sender_id'),
        'our_participated': False,
        'last_proposer': 'counter',
        'last_vol_proposer': 'counter',
        'firm_counter_yield_pct': c_y,
        'fields': {
            'bond_code': qf.get('bond_code'),
            'market': qf.get('market'),
            'bond_name': qf.get('bond_name'),
            'tenor_raw': qf.get('tenor_raw'),
            'our_direction': our_dir,
            'yield_pct': None,
            'counter_yield_pct': c_y,
            'volume_wan': None,
            'counter_volume_wan': c_v,
            'filled_volume_wan': 0.0,
            'remaining_volume_wan': None,
            'net_price': None,
            'full_price': None,
            'counter_net_price': qf.get('net_price'),
            'counter_full_price': qf.get('full_price'),
            'our_price_form': '收益率',
            'counter_price_form': counter_form,
            'exercise_flag': qf.get('exercise_flag'),
            'settlement_raw': qf.get('settlement_raw'),
            'our_account_raw': None,
            'account_allocations': [],
            'counterparty_institution_raw': message.get('counterparty_name'),
            'counterparty_institution_from_session': bool(message.get('counterparty_name')),
            'broker_raw': qf.get('broker_raw'),
            'price_notation': 'ABSOLUTE',
            'raw_price_token': qf.get('raw_price_token'),
            'anchor_yield_pct': c_y,
        },
    }
    enrich_delivery_date_fields(inq['fields'], message.get('message_time'))
    if side not in (qf.get('volume_lots') or {}):
        _set_size_parts(inq['fields'], qf.get(side + '_volume_parts_wan'), 'counter_')
    _stamp_counter_market(inq, q_entity, state)
    _enrich_inquiry_bid_ofr_highlight(inq)
    state['inquiries'].append(inq)
    _set_focus(state, inq_id)
    current_items.append(copy.deepcopy(inq))
    target_inquiry_ids.append(inq_id)
    _link_message_entity(state, mid, inq_id)
    _upsert_bond_anchor(
        state,
        bond_code=qf.get('bond_code'),
        market=qf.get('market'),
        bond_name=qf.get('bond_name'),
        inquiry_id=inq_id,
        message_id=mid,
    )
    if 'COUNTER_QUOTE' not in intents:
        intents.append('COUNTER_QUOTE')
    side_cn = '出' if side == 'ofr' else '要'
    attribution_records.append((
        'L1_EXPLICIT_BOND',
        f"对手单券单行定向报价（价+量+{side_cn}）建询价 {inq_id}，我方方向 {our_dir}",
    ))
    return inq


def build_business_records(state: dict, current_mid=None) -> list[dict]:
    """汇总当前会话的活跃/近期询价记录与每只活跃债券锚点的最新有效盘口，避免堆叠历史旧盘口。"""
    records = []
    all_inqs = state.get('inquiries', [])
    active_inqs = [inq for inq in all_inqs if inq.get('status') not in ('cancelled', 'expired', 'filled')]
    terminal_inqs = [inq for inq in all_inqs if inq.get('status') in ('cancelled', 'expired', 'filled')][-8:]
    kept_inq_ids = {inq['inquiry_id'] for inq in [*active_inqs, *terminal_inqs]}
    for inq in all_inqs:
        if inq['inquiry_id'] not in kept_inq_ids:
            continue
        records.append({
            'record_id': inq['business_quote_id'],
            'entity_type': 'inquiry',
            'inquiry_id': inq['inquiry_id'],
            'related_quote_ids': list(inq.get('related_quote_ids', []))[-10:],
            'version': inq['version'],
            'status': inq['status'],
            'active': inq['status'] not in ('cancelled', 'expired'),
            'fields': copy.deepcopy(inq['fields']),
            'source_message_ids': list(inq.get('source_message_ids', []))[-12:],
        })
    # 历史只带最近的锚点，本轮新报的多券、多档须完整呈现。
    latest_quote_by_bkey: dict[str, dict] = {}
    for q in state.get('quotes', []):
        if q.get('status') != 'active':
            continue
        bk = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
        key = bk if bk != 'UNKNOWN' else q['quote_id']
        if key in latest_quote_by_bkey:
            del latest_quote_by_bkey[key]
        latest_quote_by_bkey[key] = q
    visible = {q['quote_id'] for q in list(latest_quote_by_bkey.values())[-33:]}
    for q in state.get('quotes', []):
        if q.get('status') != 'active':
            continue
        if q['quote_id'] not in visible and not (current_mid and q.get('source_message_id') == current_mid):
            continue
        records.append({
            'record_id': q['quote_id'],
            'entity_type': 'quote',
            'quote_id': q['quote_id'],
            'version': q['version'],
            'status': q['status'],
            'active': True,
            'fields': copy.deepcopy(q['fields']),
            'source_message_ids': list(q.get('source_message_ids', []))[-12:],
        })
    return records


_RECEIPT_FIELD_KEYS = (
    'agreement_no', 'bond_code', 'market', 'bond_name', 'our_direction',
    'yield_pct', 'net_price', 'full_price', 'volume_wan',
    'counterparty_name', 'seller_raw', 'buyer_raw',
    'our_account_raw', 'counterparty_account_raw',
    'settlement_raw', 'clearing_time', 'exercise_flag',
)
_COMPACT_DEAL_FIELD_KEYS = _RECEIPT_FIELD_KEYS + (
    'price_form', 'account_allocations', 'counterparty_account_allocations', 'settlement_speed', 'delivery_date',
)


def _receipt_snapshot(deal, mid, leg):
    """只读回执固定在核对当轮，后续修改和同消息其他交易不能改变其价量与产品。"""
    fields = deal.get('fields') or {}
    return {
        'deal_id': deal['deal_id'], 'original_deal_id': deal['deal_id'], 'version': deal.get('version', 1),
        'original_source_message_id': deal.get('source_message_id'), 'source_message_id': mid,
        'inquiry_id': deal.get('inquiry_id'), 'trade_day': deal.get('trade_day'), 'trade_time': deal.get('trade_time'),
        'status': 'confirmed', 'counts_as_deal': False, 'leg_no': leg,
        'fields': {k: fields[k] for k in _RECEIPT_FIELD_KEYS if fields.get(k) not in (None, '')},
    }


def _compact_deal_summary(deal: dict) -> dict:
    """高成交日超预算时，为较早的已完成成交保留紧凑身份摘要（支持查重、改成交定位与约定号冲突校验）。"""
    fields = deal.get('fields') or {}
    slim_fields = {
        k: fields[k] for k in _COMPACT_DEAL_FIELD_KEYS
        if fields.get(k) not in (None, '', [])
    }
    if fields.get('counterparty_from_session') is True:
        slim_fields['counterparty_from_session'] = True
    summary = {
        'deal_id': deal.get('deal_id'),
        'version': deal.get('version', 1),
        'status': deal.get('status'),
        'confirmation_stage': deal.get('confirmation_stage') or fields.get('confirmation_stage'),
        'fields': slim_fields,
    }
    for k in ('trade_day', 'trade_time', 'source_message_id', 'updated_message_id', 'inquiry_id', 'quote_id',
              'root_quote_key', 'source_quote_version', 'reserved_volume_wan', 'volume_revision_message_id',
              'last_revision', 'product_evidence', 'proposal_before_confirmation',
              'allocated_to_deal_ids', 'provisional_deal_id'):
        if deal.get(k):
            summary[k] = deal[k]
    if deal.get('counts_as_deal') is False:
        summary['counts_as_deal'] = False
    # 零核量表示汇总单只核对。省略零值会让旧状态的回退算法误扣整笔量。
    if deal.get('credited_volume_wan') is not None:
        summary['credited_volume_wan'] = deal['credited_volume_wan']
    chain = deal.get('confirmation_chain')
    if isinstance(chain, list) and chain:
        summary['confirmation_chain'] = [
            {key: c[key] for key in ('stage', 'message_id') if c.get(key)}
            for c in chain if isinstance(c, dict) and c.get('stage')
        ]
    return summary


def _strip_bond_anchor_aliases(state: dict) -> bool:
    """Level >= 2 压缩：剥离 bond_anchors 中可由规范 code/name 重建的 aliases 与空字段。"""
    changed = False
    anchors = state.get('bond_anchors')
    if not isinstance(anchors, dict):
        return False
    for k, anc in list(anchors.items()):
        if not isinstance(anc, dict):
            continue
        compact = {ak: av for ak, av in anc.items() if ak != 'aliases' and av is not None and av != []}
        if len(compact) < len(anc):
            anchors[k] = compact
            changed = True
    return changed


def _compaction_protected_deal_ids(state: dict) -> set[str]:
    """当日成交须能按约定号或四要素再定位，跨日后只额外保留未结案及待修改的成交。"""
    ids = {str(state[k]) for k in ('pending_deal_amend_id', 'amendment_receipt_id') if state.get(k)}
    latest = (state.get('seen_message_ids') or [None])[-1]
    current = (state.get('sources') or {}).get(latest) or {}
    today = _business_date(current) if current.get('message_time') else state.get('business_date')
    for d in state.get('deals') or []:
        day = d.get('trade_day')
        source = (state.get('sources') or {}).get(d.get('source_message_id')) or {}
        undated = not day and d.get('source_message_id') and not source.get('message_time')
        # 时间缺失不能证明已跨日。待中介单的在途确认也须保留至正式核量。
        pending = d.get('confirmation_stage') in _CHAIN_ROBOT_STAGES and not any(
            c.get('stage') in _CHAIN_BROKER_STAGES for c in _deal_chain(d))
        if d.get('deal_id') and (d.get('status') == 'matched' or (
                d.get('status') == 'confirmed' and (pending or undated or (day and (not today or day == today))))):
            ids.add(str(d['deal_id']))
    return ids


def _compaction_hot_deal_ids(state: dict, cur_k: str, cur_link_eids: set[str]) -> set[str]:
    """只对未闭环、待修改、本轮触达及近期确认的成交传递保护关联询价/行情/原文，避免单日上百笔已确认成交撑爆状态。"""
    hot = {str(state[k]) for k in ('pending_deal_amend_id', 'amendment_receipt_id') if state.get(k)}
    confirmed_ids: list[str] = []
    for d in state.get('deals') or []:
        did = str(d.get('deal_id') or '')
        if not did:
            continue
        if (d.get('status') == 'matched'
                or did in cur_link_eids
                or (cur_k and cur_k in (str(d.get('source_message_id') or ''), str(d.get('updated_message_id') or '')))):
            hot.add(did)
        elif d.get('status') == 'confirmed':
            confirmed_ids.append(did)
    hot.update(confirmed_ids[-10:])
    return hot


def _evict_deals(deals: list[dict], protected_ids: set[str], drop_n: int) -> list[dict]:
    """按优先级从旧到新淘汰 drop_n 笔成交：先撤销/作废，再已被中介成交单收口的，最后其他已确认的；受保护的不动。"""
    if drop_n <= 0:
        return list(deals)

    def _chain_closed(d: dict) -> bool:
        chain = d.get('confirmation_chain') or (d.get('fields') or {}).get('confirmation_chain') or []
        return any(isinstance(x, dict) and x.get('stage') == 'broker_ticket' for x in chain)

    def _rank(d: dict) -> int:
        if d.get('status') in ('withdrawn', 'cancelled'):
            return 0
        return 1 if _chain_closed(d) else 2

    order = sorted(
        (idx for idx, d in enumerate(deals) if str(d.get('deal_id')) not in protected_ids),
        key=lambda idx: (_rank(deals[idx]), idx),
    )
    drop = set(order[:drop_n])
    return [d for idx, d in enumerate(deals) if idx not in drop]


def _compact_spot_state(state: dict, current_mid: str | None = None, max_chars: int = 70000, *, for_wire=True) -> dict:
    """每轮归约末尾对 state 执行无损滑动窗口淘汰，100% 保留活跃询价、本轮/焦点目标及其关联锚点/报价，严格满足 Dify < 80,000 字符上限。"""
    restored = restore_workflow_object(state, 'state')
    if restored is not state:
        state.clear()
        state.update(restored)
    active_statuses = {'inquiring', 'negotiating', 'matched'}
    cur_k = str(current_mid) if current_mid else ''
    inqs = state.get('inquiries') or []
    act_inqs = [i for i in inqs if i.get('status') in active_statuses]
    terminal_qids = {
        qid for i in inqs if i.get('status') not in active_statuses for qid in i.get('related_quote_ids') or []
    }
    term_inqs = [i for i in inqs if i.get('status') not in active_statuses][-10:]
    # 待确认/待改口的成交单、焦点询价与本轮触达/链接询价永不淘汰；较早的当日已确认成交仅保留自身身份，不传递钉死已结案询价/原行情/长原文。
    protected_deal_ids = _compaction_protected_deal_ids(state)
    cur_link_eids = (
        {str(e) for e in ((state.get('message_quote_links') or {}).get(cur_k) or []) if e}
        if cur_k else set()
    )
    hot_deal_ids = _compaction_hot_deal_ids(state, cur_k, cur_link_eids)
    deal_inq_ids = {
        str(d.get('inquiry_id')) for d in (state.get('deals') or [])
        if str(d.get('deal_id') or '') in hot_deal_ids and d.get('inquiry_id')
    }
    protected_inq_ids: set[str] = set(deal_inq_ids)
    if state.get('focus_inquiry_id'):
        protected_inq_ids.add(str(state['focus_inquiry_id']))
    for i in inqs:
        iid = str(i.get('inquiry_id') or '')
        if not iid:
            continue
        if (
            iid in cur_link_eids
            or (cur_k and (
                str(i.get('created_message_id') or '') == cur_k
                or str(i.get('updated_message_id') or '') == cur_k
                or cur_k in (str(m) for m in (i.get('source_message_ids') or []))
            ))
        ):
            protected_inq_ids.add(iid)
    # 只保留可冲回、可补核量的父询价，不据此钉住历史长原文或所有旧盘口。
    booked_inq_ids = {
        d['inquiry_id'] for d in (state.get('deals') or ()) if d.get('inquiry_id')
        and d.get('deal_id') in protected_deal_ids and d.get('status') in ('matched', 'confirmed')
    }
    kept_inq_ids = {i['inquiry_id'] for i in [*act_inqs, *term_inqs]} | protected_inq_ids
    state['inquiries'] = [i for i in inqs if i['inquiry_id'] in kept_inq_ids]
    for i in state['inquiries']:
        if i.get('status') in active_statuses:
            continue
        if len(i.get('source_message_ids') or []) > 15:
            i['source_message_ids'] = i['source_message_ids'][-15:]
        if len(i.get('related_quote_ids') or []) > 12:
            i['related_quote_ids'] = i['related_quote_ids'][-12:]

    protected_qids: set[str] = set()
    protected_qids_hard: set[str] = set()
    protected_bkeys: set[str] = set()
    for i in state['inquiries']:
        is_act = i.get('status') in active_statuses
        is_prot = str(i.get('inquiry_id') or '') in protected_inq_ids
        if is_act or is_prot:
            rel_q = [str(q) for q in (i.get('related_quote_ids') or []) if q]
            protected_qids.update(rel_q)
            if is_prot:
                protected_qids_hard.update(rel_q)
            bk = _bond_key(i['fields'].get('bond_code'), i['fields'].get('bond_name'))
            if bk != 'UNKNOWN':
                protected_bkeys.add(bk)
    if state.get('focus_quote_id'):
        protected_qids.add(state['focus_quote_id'])
        protected_qids_hard.add(str(state['focus_quote_id']))
    for e in cur_link_eids:
        if e.startswith('sq-'):
            protected_qids.add(e)
            protected_qids_hard.add(e)
    for q in (state.get('quotes') or []):
        qid = str(q.get('quote_id') or '')
        if qid and cur_k and (
            str(q.get('source_message_id') or '') == cur_k
            or str(q.get('updated_message_id') or '') == cur_k
        ):
            protected_qids.add(qid)
            protected_qids_hard.add(qid)
    protected_qids.update((state.get('recent_batch_quote_ids') or [])[-35:])

    fuzzies = state.get('fuzzy_inquiries') or []
    active_fid = state.get('active_fuzzy_inquiry_id')
    kept_fuzzies = []
    for fz in fuzzies:
        if fz.get('fuzzy_inquiry_id') == active_fid or fz in fuzzies[-8:]:
            if len(fz.get('candidate_quote_ids') or []) > 35:
                fz['candidate_quote_ids'] = fz['candidate_quote_ids'][-35:]
            if len(fz.get('source_message_ids') or []) > 12:
                fz['source_message_ids'] = fz['source_message_ids'][-12:]
            kept_fuzzies.append(fz)
            if fz.get('status') in ('open', 'quoted'):
                protected_qids.update(fz.get('candidate_quote_ids') or [])
    state['fuzzy_inquiries'] = kept_fuzzies

    quotes = state.get('quotes') or []
    for q in quotes:
        if len(str(q.get('evidence_text') or '')) > 200:
            q['evidence_text'] = str(q['evidence_text'])[:200]
        if len(q.get('source_message_ids') or []) > 12:
            q['source_message_ids'] = q['source_message_ids'][-12:]
    # 活跃档位均可按原编号引用，只有非活跃且无关联的行情才参与历史窗口淘汰。
    inactive_quotes = [q for q in quotes if q.get('status') != 'active']
    kept_qids = (
        {q['quote_id'] for q in quotes if q.get('status') == 'active'}
        | {q['quote_id'] for q in inactive_quotes[-6:]} | protected_qids
    )
    state['quotes'] = [q for q in quotes if q['quote_id'] in kept_qids]

    for q in state['quotes']:
        if q.get('status') == 'active' or str(q.get('quote_id') or '') in protected_qids_hard:
            bk = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
            if bk != 'UNKNOWN':
                protected_bkeys.add(bk)

    anchors = state.get('bond_anchors') or {}
    if len(anchors) > 45:
        sorted_anc_items = sorted(
            anchors.items(),
            key=lambda kv: (kv[0] in protected_bkeys, kv[1].get('turn_seq', 0)),
        )
        keep_count = max(45, len(protected_bkeys))
        state['bond_anchors'] = dict(sorted_anc_items[-keep_count:])

    deals = state.get('deals') or []
    for d in deals:
        if len(str(d.get('evidence_text') or '')) > 200:
            d['evidence_text'] = str(d['evidence_text'])[:200]
    if len(deals) > 15:
        state['deals'] = _evict_deals(deals, protected_deal_ids, len(deals) - 15)

    if len(state.get('issues') or []) > 20:
        state['issues'] = state['issues'][-20:]

    seen_ids = state.get('seen_message_ids') or []

    protected_source_mids: set[str] = {cur_k} if cur_k else set()
    for i in state['inquiries']:
        if i.get('status') in active_statuses or str(i.get('inquiry_id') or '') in protected_inq_ids:
            for mk in ('created_message_id', 'updated_message_id'):
                if i.get(mk):
                    protected_source_mids.add(str(i[mk]))
            for sm in (i.get('source_message_ids') or []):
                if sm:
                    protected_source_mids.add(str(sm))
    for q in state['quotes']:
        if q.get('status') == 'active' or str(q.get('quote_id') or '') in protected_qids_hard:
            for mk in ('source_message_id', 'updated_message_id'):
                if q.get(mk):
                    protected_source_mids.add(str(q[mk]))

    def _reconcile_spot_refs() -> None:
        """写回前同步清理 message_quote_links / focus / 批量缓存 / bond_anchors 中的已淘汰悬空引用。"""
        live_inq_ids = {str(i['inquiry_id']) for i in (state.get('inquiries') or []) if i.get('inquiry_id')}
        live_qids = {str(q['quote_id']) for q in (state.get('quotes') or []) if q.get('quote_id')}
        live_deal_ids = {str(d['deal_id']) for d in (state.get('deals') or []) if d.get('deal_id')}
        live_fids = {str(f['fuzzy_inquiry_id']) for f in (state.get('fuzzy_inquiries') or []) if f.get('fuzzy_inquiry_id')}
        valid_eids = live_inq_ids | live_qids | live_deal_ids | live_fids

        raw_links = state.get('message_quote_links') or {}
        cleaned_l: dict[str, list[str]] = {}
        for m_k, e_list in raw_links.items():
            kept_e = [eid for eid in (e_list or []) if str(eid) in valid_eids]
            if kept_e:
                cleaned_l[m_k] = kept_e
        state['message_quote_links'] = cleaned_l

        if isinstance(state.get('focus_inquiry_stack'), list):
            state['focus_inquiry_stack'] = [eid for eid in state['focus_inquiry_stack'] if str(eid) in live_inq_ids]
        if state.get('focus_inquiry_id') and str(state['focus_inquiry_id']) not in live_inq_ids:
            stack = state.get('focus_inquiry_stack') or []
            fallback_fid = stack[-1] if stack else next(
                (i['inquiry_id'] for i in reversed(state.get('inquiries') or []) if i.get('status') in active_statuses),
                None,
            )
            state['focus_inquiry_id'] = fallback_fid
        if state.get('focus_quote_id') and str(state['focus_quote_id']) not in live_qids:
            state['focus_quote_id'] = None
        if state.get('active_fuzzy_inquiry_id') and str(state['active_fuzzy_inquiry_id']) not in live_fids:
            state['active_fuzzy_inquiry_id'] = None
        if isinstance(state.get('recent_batch_inquiry_ids'), list):
            state['recent_batch_inquiry_ids'] = [eid for eid in state['recent_batch_inquiry_ids'] if str(eid) in live_inq_ids]
        for qk in ('recent_batch_quote_ids', 'recent_directed_quote_ids'):
            if isinstance(state.get(qk), list):
                state[qk] = [qid for qid in state[qk] if str(qid) in live_qids]
        for anchor in (state.get('bond_anchors') or {}).values():
            if not isinstance(anchor, dict):
                continue
            if anchor.get('last_inquiry_id') and str(anchor['last_inquiry_id']) not in live_inq_ids:
                anchor['last_inquiry_id'] = None
            if anchor.get('last_quote_id') and str(anchor['last_quote_id']) not in live_qids:
                anchor['last_quote_id'] = None
                anchor['book_source'] = None
            if anchor.get('last_deal_id') and str(anchor['last_deal_id']) not in live_deal_ids:
                anchor['last_deal_id'] = None

    _reconcile_spot_refs()

    sources = state.get('sources') or {}
    if len(seen_ids) > 120:
        referenced = protected_source_mids | set(state['message_quote_links'])
        state['seen_message_ids'] = [mid for mid in seen_ids[:-120] if mid in referenced] + seen_ids[-120:]
    keep_source_mids = set(state['seen_message_ids'][-35:]) | set(state['message_quote_links'].keys()) | protected_source_mids
    pruned_sources = {}
    for s_mid, src in list(sources.items()):
        if s_mid not in keep_source_mids:
            continue
        src_copy = dict(src)
        cap = 500 if s_mid == current_mid else 240
        if len(str(src_copy.get('raw_text') or '')) > cap:
            src_copy['raw_text'] = str(src_copy['raw_text'])[:cap]
        pruned_sources[s_mid] = src_copy
    if len(pruned_sources) > 45:
        keys_s = list(pruned_sources.keys())
        non_prot_s = [k for k in keys_s if k not in protected_source_mids]
        drop_n = min(len(non_prot_s), len(keys_s) - 45)
        drop_s = set(non_prot_s[:drop_n])
        pruned_sources = {k: v for k, v in pruned_sources.items() if k not in drop_s}
    state['sources'] = pruned_sources

    def _finish_window() -> None:
        # 保留可反向核量的数据，不将已全额成交的旧询价、原行情和长原文留在当前列表。
        cold = booked_inq_ids - {i['inquiry_id'] for i in state['inquiries']}
        booked = {k: v for k, v in (state.get('booked_inquiries') or {}).items() if k in cold}
        for row in inqs:
            if row['inquiry_id'] not in cold or row.get('status') != 'filled':
                continue
            snapshot = {k: row[k] for k in ('inquiry_id', 'business_quote_id', 'version', 'status', 'deal_locked',
                                             'closed_deal_id', 'closed_deal_ids',
                                             'created_message_id', 'updated_message_id', 'counterparty_sender_id') if k in row}
            snapshot['source_message_ids'] = (row.get('source_message_ids') or [])[-2:]
            snapshot['related_quote_ids'] = []
            snapshot['fields'] = {k: v for k, v in row['fields'].items() if v is not None and k in (
                'bond_code', 'bond_name', 'market', 'our_direction', 'volume_wan', 'counter_volume_wan',
                'filled_volume_wan', 'remaining_volume_wan', 'yield_pct', 'net_price', 'full_price',
                'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'our_price_form', 'counter_price_form',
                'our_account_raw', 'counterparty_account_raw', 'counterparty_institution_raw', 'settlement_raw',
            )}
            booked[row['inquiry_id']] = snapshot
        if booked:
            state['booked_inquiries'] = booked
        else:
            state.pop('booked_inquiries', None)
        # 失去结案记录的旧行情不能再被当成未承接的新档。
        retired = terminal_qids - {
            qid for i in state['inquiries'] for qid in i.get('related_quote_ids') or []
        } - protected_qids_hard
        if retired:
            state['quotes'] = [q for q in state['quotes'] if q['quote_id'] not in retired]
        _reconcile_spot_refs()

    def _pack_window() -> None:
        base_keep = protected_inq_ids | protected_qids_hard | protected_deal_ids
        narrow_keep = {
            str(state[k]) for k in ('focus_inquiry_id', 'focus_quote_id', 'active_fuzzy_inquiry_id', 'pending_deal_amend_id', 'amendment_receipt_id')
            if state.get(k)
        } | {str(i['inquiry_id']) for i in (state.get('inquiries') or []) if i.get('status') in active_statuses and i.get('inquiry_id')} | hot_deal_ids
        try:
            packed = pack_workflow_object(
                state, 'state', max_chars,
                keep_ids=base_keep,
                keep_sources={cur_k} if cur_k else (),
            )
        except ValueError as exc:
            if str(exc) != 'WORKFLOW_STATE_TOO_LARGE':
                raise
            # 外层预览被 bond_anchors.aliases 或大批 keep_ids 撑大时，剥离可重建的锚点别名后再试（归档内保留有效业务状态）。
            _strip_bond_anchor_aliases(state)
            packed = None
            for cand_keep in (base_keep, narrow_keep):
                try:
                    packed = pack_workflow_object(
                        state, 'state', max_chars,
                        keep_ids=cand_keep,
                        keep_sources={cur_k} if cur_k else (),
                    )
                    break
                except ValueError as exc2:
                    if str(exc2) != 'WORKFLOW_STATE_TOO_LARGE':
                        raise
            if packed is None:
                raise ValueError('WORKFLOW_STATE_TOO_LARGE')
        state.clear()
        state.update(json.loads(packed))

    # 同一段消息的入口编号长度不同，不能由报文大小决定业务状态和保留的历史。
    _finish_window()
    if not for_wire:
        return state

    def _dump_len() -> int:
        return len(json.dumps(state, ensure_ascii=False, allow_nan=False, separators=(',', ':')))

    if _dump_len() <= max_chars:
        return state
    try:
        _pack_window()
        return state
    except ValueError as exc:
        if str(exc) != 'WORKFLOW_STATE_TOO_LARGE':
            raise

    # 仅在无损封装也超出传输预算时，才在传输副本上收缩历史（Level >= 2）。
    _strip_bond_anchor_aliases(state)
    for item in [*state['inquiries'], *state['quotes']]:
        item['fields'] = {k: v for k, v in item['fields'].items() if v is not None and v != []}
    if len(state.get('deals') or []) > 10:
        compacted_deals = []
        for d in state['deals']:
            did = str(d.get('deal_id') or '')
            if d.get('status') == 'confirmed' and did not in hot_deal_ids:
                compacted_deals.append(_compact_deal_summary(d))
            else:
                compacted_deals.append(d)
        state['deals'] = compacted_deals
    over_budget = _dump_len() > max_chars
    if over_budget:
        for s_mid, src in list(state['sources'].items()):
            if s_mid != current_mid and len(str(src.get('raw_text') or '')) > 100:
                src['raw_text'] = str(src['raw_text'])[:100]
        over_budget = _dump_len() > max_chars
    # 批量淘汰循环：每次按批次削减陈旧项后再测一次序列化长度，避免逐条删除引发 O(N^2) JSON 序列化开销
    while over_budget:
        progressed = False
        if len(state.get('sources', {})) > 5:
            non_cur = [k for k in state['sources'] if k not in protected_source_mids]
            drop_n = max(1, (len(non_cur) - 4) // 2)
            for k in non_cur[:drop_n]:
                del state['sources'][k]
                progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        # 先清无效行情与不挂在成交上的终态询价，最后才动成交单（受保护成交单/询价/行情永不淘汰）。
        inact_q_indices = [
            idx for idx, q in enumerate(state['quotes'])
            if q.get('status') != 'active' and str(q.get('quote_id') or '') not in protected_qids_hard
        ]
        if inact_q_indices:
            drop_set = set(inact_q_indices[:max(1, len(inact_q_indices) // 2)])
            state['quotes'] = [q for idx, q in enumerate(state['quotes']) if idx not in drop_set]
            progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        live_deal_inq_ids = {
            str(d.get('inquiry_id')) for d in state.get('deals', [])
            if d.get('inquiry_id') and str(d.get('deal_id') or '') in hot_deal_ids and d.get('status') not in ('withdrawn', 'cancelled')
        }
        term_indices = [
            idx for idx, i in enumerate(state['inquiries'])
            if i.get('status') not in active_statuses
            and str(i.get('inquiry_id') or '') not in live_deal_inq_ids
            and i.get('inquiry_id') not in booked_inq_ids
            and str(i.get('inquiry_id') or '') not in protected_inq_ids
        ]
        if term_indices:
            drop_set = set(term_indices[:max(1, len(term_indices) // 2)])
            state['inquiries'] = [i for idx, i in enumerate(state['inquiries']) if idx not in drop_set]
            progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        if len(state.get('deals', [])) > 2:
            before_n = len(state['deals'])
            drop_n = max(1, (before_n - 2) // 2)
            state['deals'] = _evict_deals(state['deals'], protected_deal_ids, drop_n)
            if len(state['deals']) < before_n:
                progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        kept_deal_inq_ids = {
            str(d.get('inquiry_id')) for d in state.get('deals', [])
            if str(d.get('deal_id') or '') in hot_deal_ids and d.get('inquiry_id')
        }
        term_indices = [
            idx for idx, i in enumerate(state['inquiries'])
            if i.get('status') not in active_statuses
            and str(i.get('inquiry_id') or '') not in kept_deal_inq_ids
            and i.get('inquiry_id') not in booked_inq_ids
            and str(i.get('inquiry_id') or '') not in protected_inq_ids
        ]
        if term_indices:
            drop_set = set(term_indices[:max(1, len(term_indices) // 2)])
            state['inquiries'] = [i for idx, i in enumerate(state['inquiries']) if idx not in drop_set]
            progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        act_bkeys = {_bond_key(i['fields'].get('bond_code'), i['fields'].get('bond_name')) for i in act_inqs} | protected_bkeys
        anc_keys = [k for k in state.get('bond_anchors', {}) if k not in act_bkeys]
        if anc_keys and len(state['bond_anchors']) > max(10, len(act_inqs)):
            drop_n = max(1, len(anc_keys) // 2)
            for k in anc_keys[:drop_n]:
                del state['bond_anchors'][k]
                progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        # 若超预算且仍有未压缩的当日已确认成交，将其进一步压为紧凑身份摘要。
        if any(d.get('status') == 'confirmed' and 'evidence_text' in d for d in state.get('deals', [])):
            state['deals'] = [
                _compact_deal_summary(d) if d.get('status') == 'confirmed' and 'evidence_text' in d else d
                for d in state['deals']
            ]
            progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        # 已无可淘汰的历史时，交给传输层无损封装，不能删除未结案的询价。
        if not progressed:
            break
        over_budget = _dump_len() > max_chars

    _finish_window()
    if _dump_len() > max_chars:
        _pack_window()
    return state


def _ignore_spot_turn(state, message, reason, *, withdrawn_count=0):
    """保留回执、顺序及应答分界，禁止用资讯或撤回包装反向修改业务。"""
    mid = str(message['message_id'])
    state['turn_seq'] += 1
    state['version'] += 1
    state['seen_message_ids'].append(mid)
    state.pop('pending_deal_product_question', None)
    state['sources'][mid] = {k: message.get(k) for k in (
        'message_id', 'message_direction', 'message_time', 'sender_id', 'withdrawn_message_id')}
    keep = reason == 'NON_EXECUTABLE_DOCUMENT'
    state['sources'][mid].update(raw_text=message['raw_text'] if keep else '', ignored_reason=reason)
    if keep:
        state['sources'][mid]['input_fingerprint'] = conversation_fingerprint(message)
    _compact_spot_state(state, current_mid=mid, for_wire=False)
    result = _format_spot_output(
        state, message, processing_status='ok', intents=['IGNORE_NON_SPOT'],
        quote_results=[], amendment_results=[], deal_results=[], message_items=[], shorthands=[],
        issues=[], attr_level='NONE', attr_reason='已忽略', target_inquiry_ids=[], target_quote_ids=[],
        gate_reasons=[reason], gated_only=True)
    result['message_analysis'].update(ignored_reason=reason, observation_only=True,
                                      primary_intent_cn='已忽略', intents_cn=['已忽略'])
    if reason == 'WITHDRAWN_COPY' and withdrawn_count:
        result['message_analysis'].update(primary_intent_cn='成交', intents_cn=['成交'],
            withdrawn_receipt_count=withdrawn_count, source_intent='DEAL_REPORT', counts_as_deal=False)
    result.update(business_rows=[], entity_lookup_requests=[])
    return result


def _resolve_inferred_market_codes(state, raw, *, full_raw=None):
    """同市场同一完整简称的唯一在谈询价以新原文券码为准，保护已明确的代码与成交。"""
    pending = [i for i in _active_inquiries(state)
               if i['fields'].get('bond_code_source') == 'master' and not _is_focus_closed(state, i)
               and not i.get('deal_locked') and not i['fields'].get('filled_volume_wan')]
    if not pending:
        return
    def _collect_pairs(text):
        found = {}
        for line in (text or '').splitlines():
            hit = BOND_CODE_FULL_RE.search(line)
            if not hit:
                continue
            code, market = hit[1], hit[2].upper()
            name = _bound_bond_name(line, code, market)
            if name:
                found.setdefault(_norm_bond_name_key(name), set()).add((code, market))
        return found
    pairs = _collect_pairs(raw)
    full_pairs = _collect_pairs(full_raw) if full_raw and full_raw != raw else pairs
    for inquiry in pending:
        fields = inquiry['fields']
        name = _norm_bond_name_key(fields.get('bond_name'))
        if len(pairs.get(name, ())) != 1 or len(full_pairs.get(name, ())) != 1:
            continue
        code, market = next(iter(pairs[name]))
        old = fields.get('bond_code')
        if (not old or fields.get('market') not in (None, '', market)
                or any(d.get('inquiry_id') == inquiry['inquiry_id'] for d in state['deals'])):
            continue
        if code == old:
            fields.pop('bond_code_source', None)
            continue
        # 已有原文报价、并存多笔同名标的、或不同市场，均不能凭简称重新关联。
        if (inquiry.get('related_quote_ids') or any(i is not inquiry and
                _norm_bond_name_key(i['fields'].get('bond_name')) == name for i in _active_inquiries(state))):
            continue
        anchors = state['bond_anchors']
        old_key = _find_anchor_key(state, old, None, fields.get('market'))
        anchor = anchors.get(old_key)
        new_key = _bond_key(code, None)
        if (not anchor or anchor.get('bond_code_source') != 'master' or anchor.get('last_quote_id')
                or new_key in anchors or _norm_bond_name_key(anchor.get('bond_name')) != name):
            continue
        fields.update(bond_code=code, market=market)
        fields.pop('bond_code_source', None)
        fields.pop('security_id', None)
        del anchors[old_key]
        anchor.pop('bond_code_source', None)
        anchor.update(bond_key=new_key, bond_code=code, market=market,
                      aliases=_build_bond_aliases(fields.get('bond_name'), code, market))
        anchors[new_key] = anchor


def _spot_held_ids(state, message, text, subject=None):
    """否定动作仍要留下被点名的对象，但没有更新授权。"""
    focus = state.get('conversation_focus') or {}
    ref = _build_reference_context(state, message)
    ids = (_lot_reference_ids(message, ref) if ref['has_reference'] or message.get('target_quote_id')
           else set(focus.get('group_ids') or focus.get('ids') or ()))
    name = subject or re.split(r'不(?:要|用)?(?:动|改|变)|保持|别动|维持', text, maxsplit=1)[0].strip()
    for table,key in (('deals','deal_id'),('inquiries','inquiry_id'),('quotes','quote_id')):
        candidates = [q for q in state[table] if q.get(key) in ids and
                      (not name or _turn_matches_name(q, name))]
        if len(candidates) == 1:
            return [candidates[0][key]]
    return []


def _spot_part_origin(message, part, unit):
    """复用正文筛选时的原文映射。交给产品匹配与修订取证的坐标都属于外部消息。"""
    ranges = message.get('business_ranges')
    if not ranges:
        part['source_raw_text'] = message['raw_text']
        part['business_ranges'] = [(unit['start'],unit['end'])]
        return
    cursor = 0
    spans = []
    for a,b in ranges:
        left = max(0,unit['start']-cursor)
        right = min(b-a,unit['end']-cursor)
        if left < right:
            spans.append((a+left,a+right))
        cursor += b-a+1
    part['source_raw_text'] = message.get('source_raw_text') or ''
    part['business_ranges'] = spans


def _spot_program(state, message, units, product_resolver):
    """按原文位置执行。上一句的成功状态可以提供业务依据，独立句不共用数量或动作。"""
    staged = state
    records = []
    # 同一组点名指令先在组开始时核对目标。句界保持不变，冲突或例外失配时整组不落账。
    named = all(unit.get('subject_text') for unit in units)
    selected = [_spot_held_ids(state,message,u['text'],u['subject_text']) for u in units] if named else []
    denied = {key for u,ids in zip(units,selected) if u['action']=='hold' for key in ids}
    blocked = named and (not all(selected) or any(
        denied.intersection(ids) for u,ids in zip(units,selected) if u['action']!='hold'))
    assigned = set()
    for unit, ids in zip(units, selected):
        if unit['action']=='amend':
            if not unit.get('sequential') and assigned.intersection(ids):
                blocked = True
            assigned.update(ids)
    for seq, unit in enumerate(units, 1):
        part = conversation_part(message, unit, seq)
        _spot_part_origin(message,part,unit)
        unit = dict(unit)
        if blocked:
            unit['target_ids'] = selected[seq-1]
            result = dict(state=state, message_id=part['message_id'],processing_status='needs_clarification',
                          issues=[dict(code='AMBIGUOUS_BATCH_TARGET',message_id=part['message_id'])])
        elif unit['action'] == 'hold':
            unit['target_ids'] = _spot_held_ids(staged, part, part['raw_text'])
            result = _format_spot_output(
                staged, part, processing_status='ok', intents=['ACK'], quote_results=[],
                amendment_results=[], deal_results=[], message_items=[], shorthands=[], issues=[],
                attr_level='NONE', attr_reason='本句明确不改', target_inquiry_ids=[], target_quote_ids=[],
                gated_only=True,
            )
        elif (records and (unit.get('sequential') or re.match(r'^(?:剩下|余下|再退|这笔|该笔)',unit['text']))
              and (records[-1][2].get('processing_status') == 'needs_clarification'
                   or records[-1][0]['action']=='hold'
                   or records[-1][0]['action']=='take' and not records[-1][2].get('deal_results'))):
            result = dict(state=staged, message_id=part['message_id'], processing_status='needs_clarification',
                          issues=[{'code':'MISSING_ORDER_TARGET','message_id':part['message_id']}])
        else:
            result = process_spot_message(part, staged, hints={}, product_resolver=product_resolver,
                                          _single_clause=True,_units=[unit])
        records.append((unit, part, result))
        staged = result['state']
    if named and (blocked or any(r.get('processing_status')=='needs_clarification' or (
            u['action']=='amend' and not set(selected[n]).intersection(
                x['id'] for x in (r.get('message_analysis') or {}).get('context_delta',{}).get('objects',[])))
            for n,(u,_,r) in enumerate(records))):
        result = _format_spot_output(
            state, message, processing_status='needs_clarification', intents=['CHAT'], quote_results=[],
            amendment_results=[], deal_results=[], message_items=[], shorthands=[],
            issues=[dict(code='AMBIGUOUS_BATCH_TARGET',message_id=message['message_id'])],
            attr_level='UNRESOLVED',attr_reason='点名修改和保留项无法逐一核对，未提交这组变更',
            target_inquiry_ids=[],target_quote_ids=[],gated_only=True)
        records = [(dict(u,target_ids=selected[n],rejected=True),part,dict(result,message_id=part['message_id']))
                   for n,(u,part,_) in enumerate(records)]
    if (not named and len(units) >= 2 and all(u['action'] == 'amend' for u in units)
            and any(
                'DEAL_LOCKED' in ((r.get('message_analysis') or {}).get('gate_reasons') or [])
                or r.get('processing_status') == 'needs_clarification'
                or bool(r.get('issues'))
                for _, _, r in records
            )):
        all_issues = [iss for _, _, r in records for iss in (r.get('issues') or [])]
        all_gates = list(dict.fromkeys(
            g for _, _, r in records for g in ((r.get('message_analysis') or {}).get('gate_reasons') or [])
        )) or ['DEAL_LOCKED']
        rolled = _format_spot_output(
            state, message,
            processing_status='needs_clarification' if all_issues else 'ok',
            intents=['CHAT'], quote_results=[], amendment_results=[], deal_results=[],
            message_items=[], shorthands=[], issues=all_issues,
            attr_level='DEAL_LOCKED', attr_reason='多字段改成交含锁定或冲突项，整条原子拒绝未落账',
            target_inquiry_ids=[], target_quote_ids=[], gate_reasons=all_gates, gated_only=True,
        )
        records = [(dict(u, rejected=True), part, dict(rolled, message_id=part['message_id'])) for u, part, _ in records]
    return conversation_finish_units(message, state, records, 'spot')


def process_spot_message(
    message: dict,
    state_input: str | dict | None = None,
    *,
    hints: dict | None = None,
    segment_sink: list | None = None,
    product_resolver=None,
    _single_clause=False,
    _units=None,
) -> dict:
    """逐消息执行现券上下文解析与状态演进，返回包含最新 state 和结构化结果的完整字典。"""
    validate_spot_message(message)
    state = load_spot_state(state_input, message)
    message, ignored_reason = message_scope(message, 'spot', state=state)
    message = scope_reply(message, 'spot')
    units = [] if ignored_reason else (
        _units if _units is not None else conversation_plan(message, 'spot'))
    if (state.get('dialog_counterparty_institution') and not message.get('counterparty_institution')
            and message.get('conversation_type') != 'group'):
        message = dict(message, counterparty_institution=state['dialog_counterparty_institution'])
    identity_profile = extract_identity_profile(message, state)
    if message.get('identity_profile') is not None:
        state['_identity_profile'] = identity_profile
    effective_direction, _sender_party_role = _resolve_effective_message_direction(message, identity_profile)
    if message.get('message_direction') != effective_direction:
        message = {**message, 'message_direction': effective_direction}
    mid = str(message['message_id'])
    if hints is None and RULE_HINTS is not None:
        hints = RULE_HINTS.get()
    if segment_sink is None and SEGMENT_SINK is not None:
        segment_sink = SEGMENT_SINK.get()
    if isinstance(hints, dict) and str(hints.get('message_id') or '') != mid:
        hints = None
    rep = _ReportCtx(segment_sink, mid, message) if isinstance(segment_sink, list) else None
    raw_text = str(message.get('raw_text') or '')
    parser_text = raw_text
    if units and len(units)==1 and len(units[0].get('document_rows') or [])>1:
        # 使用前置层已确认的行界。只在解析副本等宽换行，不改引用、原文和字段坐标。
        base = units[0]['start'] if _single_clause else 0
        layout = list(raw_text)
        for row in units[0]['document_rows'][1:]:
            pos = row['start']-base-1
            if 0 <= pos < len(layout) and layout[pos] in ';；。':
                layout[pos] = '\n'
        parser_text = ''.join(layout)
    norm_raw_orig = norm_spot_text(parser_text).strip()
    norm_raw = norm_raw_orig if norm_raw_orig.lstrip().startswith('[withdraw msg]') else strip_placeholder_noise(norm_raw_orig).strip()

    if _party_conflict(state, message):
        # 调用方复用旧会话时禁止用新对手发旧单，保留原会话供正确参与人继续。
        empty = initial_spot_state(message)
        empty['version'] = state['version']
        result = _format_spot_output(
            empty, message, processing_status='needs_clarification', intents=[],
            quote_results=[], amendment_results=[], deal_results=[], message_items=[], shorthands=[],
            issues=[{'message_id': mid, 'code': 'DIALOG_PARTY_MISMATCH',
                     'reason': '参与人与已有会话不一致，请使用对应会话。'}],
            attr_level='UNRESOLVED', attr_reason='会话参与人不一致',
            target_inquiry_ids=[], target_quote_ids=[], gate_reasons=['NO_TARGET'], gated_only=True,
        )
        result['state'] = state
        return result

    # 在展开嵌套引用前固定入口事实，首次写入和重投必须校验同一份输入。
    original_signature = conversation_fingerprint(message)
    # 幂等去重：已处理过的 message_id 不重复变更状态
    if mid in state.get('seen_message_ids', []) or mid in (state.get('message_quote_links') or {}):
        stored_signature = (state.get('sources', {}).get(mid) or {}).get('input_fingerprint')
        mismatch = bool(stored_signature and stored_signature != original_signature)
        if rep is not None:
            rep.finish_message()
        return _format_spot_output(
            state,
            message,
            processing_status='needs_clarification' if mismatch else 'ok',
            intents=['DUPLICATE_IGNORED'],
            quote_results=[],
            amendment_results=[],
            deal_results=[],
            message_items=[],
            shorthands=[],
            issues=[{'message_id':mid,'code':'MESSAGE_ID_CONFLICT'}] if mismatch else [],
            attr_level='NONE',
            attr_reason='重复消息幂等跳过',
            target_inquiry_ids=[],
            target_quote_ids=[],
        )

    # 引用：被引消息不在会话里且涉及的券全未知时，先把引文快照重放为前序消息；再归纳引用上下文
    if ignored_reason:
        if rep is not None:
            rep.finish_message()
        body = withdrawn_receipt_body(message) if ignored_reason == 'WITHDRAWN_COPY' else ''
        count = 0
        if body:
            copies, _ = parse_deal_tickets(body, message_direction=message.get('message_direction'),
                                             identity_profile=identity_profile, **_ticket_institutions(message))
            count = len(copies)
        return _ignore_spot_turn(state, message, ignored_reason, withdrawn_count=count)
    # 在重放报价快照和进入任何成交分支前核对强引用。冲突不能降级为最近一笔。
    if message.get('conversation_type') != 'group' and any(message.get(k) for k in (
            'reply_reference','reply_context','reply_snapshot','reply_to_message_id','target_quote_id')):
        check = _build_reference_context(state, message)
        error = _spot_reference_failure(state, message, check, norm_raw)
        if not error and check.get('selected_target'):
            message = dict(message,target_quote_id=check['selected_target'])
        if error:
            if rep is not None:
                rep.finish_message()
            state['turn_seq'] += 1
            state['version'] += 1
            state['seen_message_ids'].append(mid)
            state['sources'][mid] = dict(message_id=mid,raw_text='',invalid_terms=True,
                input_fingerprint=original_signature,message_time=message.get('message_time'))
            _compact_spot_state(state, current_mid=mid, for_wire=False)
            return _format_spot_output(state, message, processing_status='needs_clarification', intents=['CHAT'],
                quote_results=[], amendment_results=[], deal_results=[], message_items=[], shorthands=[],
                issues=[dict(message_id=mid,code=error,reply_to_message_id=check.get('ref_message_id'))],
                attr_level='UNRESOLVED',attr_reason='引用信息冲突，未变更单据',target_inquiry_ids=[],
                target_quote_ids=[],gate_reasons=['NO_TARGET'],gated_only=True,reference_info={
                    'reply_to_message_id':check.get('ref_message_id'),'text_source':check.get('text_source'),
                    'linked_ids':check.get('linked_ids',[])[:12],'diverged':check['diverged']})
    if len(units) > 1:
        state.pop('_retreat_offer', None)
        return _spot_program(state, message, units, product_resolver)
    if units and units[0].get('restricted'):
        return _ignore_spot_turn(state,message,'NON_EXECUTABLE_DOCUMENT')
    # 规则直调和历史重放也必须经过与工作流 pre 相同的短称续报判定。
    if '_retreat_offer' not in state and '退' in raw_text and re.search(r'(?:再|继续)\s*出', raw_text):
        handler = globals().get('prepare_reference')
        if handler is None:
            from huaxia.spot_reference import prepare_reference as handler
        state, _ = handler(message, state)
    state = _maybe_replay_reply_snapshot(state, message)
    reference = _build_reference_context(state, message)
    pending_product_question = state.pop('pending_deal_product_question', None)
    if product_resolver is not None:
        message = dict(message, _product_resolver=product_resolver)

    state['turn_seq'] = int(state.get('turn_seq', 0)) + 1
    _expire_stale_inquiries(state, message)
    if (message.get('conversation_type') != 'group' and message.get('message_direction') == 'received'
            and not reference.get('has_reference')
            and not message.get('target_quote_id') and not ACK_CTX_NEGATION_RE.search(norm_raw)
            and not CONDITIONAL_RE.search(norm_raw)):
        _resolve_inferred_market_codes(
            state,
            norm_raw,
            full_raw=norm_spot_text(message.get('source_raw_text') or raw_text).strip() if _single_clause else norm_raw,
        )
    state['seen_message_ids'].append(mid)
    state.setdefault('sources', {})[mid] = {
        'message_id': mid,
        'input_fingerprint': original_signature,
        'sender_id': message.get('sender_id'),
        'message_direction': message.get('message_direction'),
        'message_time': message.get('message_time'),
        'raw_text': raw_text,
    }
    if units and units[0].get('members'):
        state['sources'][mid]['statement_ranges'] = [(x['start'],x['end'],x['action']) for x in units[0]['members']]
    if units and units[0].get('document_rows'):
        base = units[0]['start'] if _single_clause else 0
        state['sources'][mid]['document_ranges'] = [
            (x['start']-base,x['end']-base) for x in units[0]['document_rows']]
    if reference['has_reference'] or message.get('target_quote_id'):
        state['sources'][mid]['has_reference'] = True
    prior_deal_snaps = {
        str(d.get('deal_id')): copy.deepcopy(d)
        for d in (state.get('deals') or [])
        if d.get('deal_id')
    }
    state['_deal_amend_allow'] = []

    intents: list[str] = []
    quote_results: list[dict] = []
    fuzzy_results: list[dict] = []
    amendment_results: list[dict] = []
    deal_results: list[dict] = []
    message_items: list[dict] = []
    shorthands: list[dict] = []
    issues: list[dict] = []
    attribution_records: list[tuple[str, str]] = []
    target_inquiry_ids: list[str] = []
    target_quote_ids: list[str] = []
    target_fuzzy_inquiry_ids: list[str] = []
    gate_reasons: list[str] = []
    notices: list[dict] = []
    if reference.get('diverged'):
        issues.append({
            'message_id': mid,
            'code': 'REPLY_SNAPSHOT_DIVERGED',
            'reply_to_message_id': reference.get('ref_message_id'),
        })

    # 1. 撤回消息处理（如 G101 "[withdraw msg]【国利】..."，或撤回先前发出的行情/询价消息）
    if norm_raw.lstrip().startswith('[withdraw msg]'):
        withdrawn_body = re.sub(r'^\s*\[withdraw msg\]\s*', '', norm_raw, flags=re.I).strip()
        w_deals, _ = parse_deal_tickets(
            withdrawn_body,
            message_direction=message.get('message_direction'),
            identity_profile=identity_profile,
            **_ticket_institutions(message),
        )
        w_cancelled_quotes: list[dict] = []
        w_cancelled_items: list[dict] = []
        # S8：撤回行单列。撤回既有成交时，该成交状态变更仍留在 deal_results（下游要据此撤销）；
        # 撤回一张从未生成成交的成交单时，只生成撤回记录（wd- 序列，不占用 bd- 成交编号，不进 deal_results）。
        # 两类都列入 withdrawn_results，统计成交笔数时不计。
        w_withdrawn: list[dict] = []
        withdrawn_id = message.get('withdrawn_message_id') or reference.get('ref_message_id')
        linked_deals = _reply_deals(state, {**message, 'reply_to_message_id': withdrawn_id}) if withdrawn_id else []
        # 关联过成交的应答、复诵、修改行并非成交单本身。撤回时只接受该单的原始证据。
        source_deals = [d for d in linked_deals if _deal_chain(d)
                        and str(_deal_chain(d)[-1].get('message_id')) == str(withdrawn_id)]
        if w_deals:
            for wd in w_deals:
                pool = source_deals if withdrawn_id else _live_deals(state)
                matches = [d for d in pool if d.get('status') in ('confirmed', 'matched')
                           and _ticket_terms_match(state, d, wd, message)]
                if len(matches) == 1:
                    d = matches[0]
                    _withdraw_deal(state, d, mid, target_inquiry_ids)
                    deal_results.append(copy.deepcopy(d))
                    w_withdrawn.append(copy.deepcopy(d))
                else:
                    if matches or withdrawn_id:
                        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
                    w_did = _alloc_id(state, 'withdrawn_deal', 'wd')
                    wd_fields = {k: v for k, v in wd.items() if k != 'evidence_text'}
                    wd_fields['exercise_type'] = wd_fields.get('exercise_flag')
                    p_form_w, _pv_w, p_disp_w = format_deal_price_display(
                        wd_fields.get('yield_pct'),
                        net_price=wd_fields.get('net_price'),
                        full_price=wd_fields.get('full_price'),
                    )
                    wd_fields['price_form'] = p_form_w
                    wd_fields['price_display'] = p_disp_w
                    enrich_delivery_date_fields(wd_fields, message.get('message_time'))
                    w_entity = {
                        'deal_id': w_did,
                        'withdrawn_id': w_did,
                        'inquiry_id': None,
                        'quote_id': None,
                        'status': 'withdrawn',
                        'counts_as_deal': False,
                        'withdrawn_message_id': mid,
                        'source_message_id': mid,
                        'confirmation_stage': wd.get('confirmation_stage') or 'withdrawn_ticket',
                        'fields': wd_fields,
                        'evidence_text': wd.get('evidence_text') or '',
                    }
                    w_log = state.setdefault('withdrawn_tickets', [])
                    w_log.append(copy.deepcopy(w_entity))
                    del w_log[:-20]
                    w_withdrawn.append(copy.deepcopy(w_entity))
            w_cancelled_items.extend(w_withdrawn)
        elif linked_deals:
            original = (state.get('sources') or {}).get(str(withdrawn_id), {}).get('raw_text')
            if (len(source_deals) == 1
                    and (not withdrawn_body or _norm_compare_text(withdrawn_body) == _norm_compare_text(original))):
                d = source_deals[0]
                _withdraw_deal(state, d, mid, target_inquiry_ids)
                deal_results.append(copy.deepcopy(d))
                w_withdrawn.append(copy.deepcopy(d))
                w_cancelled_items.extend(w_withdrawn)
            else:
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
        elif withdrawn_body:
            w_quotes, _ = parse_market_quotes(withdrawn_body)
            w_bkeys = {
                _field_anchor_key(state, wq) or _bond_key(wq.get('bond_code'), wq.get('bond_name'))
                for wq in w_quotes
                if wq.get('bond_code') or wq.get('bond_name')
            }
            w_exp_ancs, _ = _match_explicit_bonds_in_text(state, withdrawn_body)
            for wa in w_exp_ancs:
                if wa.get('bond_key') and wa['bond_key'] != 'UNKNOWN':
                    w_bkeys.add(wa['bond_key'])
            wb_code, _, wb_name, _ = _extract_new_bond_from_line(withdrawn_body)
            if wb_code or wb_name:
                wb_k = _find_anchor_key(state, wb_code, wb_name) or _bond_key(wb_code, wb_name)
                if wb_k != 'UNKNOWN':
                    w_bkeys.add(wb_k)
            matched_src_eids: set[str] = set()
            for s_mid, src in state.get('sources', {}).items():
                if s_mid == mid:
                    continue
                if norm_spot_text(src.get('raw_text', '')).strip() == withdrawn_body:
                    matched_src_eids.update(state.get('message_quote_links', {}).get(s_mid, []))
            withdrawal_ids = _lot_reference_ids(message, reference) or matched_src_eids
            for q in state.get('quotes', []):
                if withdrawal_ids and not _lot_is_referenced(q, withdrawal_ids):
                    continue
                if q.get('status') != 'active':
                    continue
                q_bk = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
                ev_match = len(withdrawn_body) >= 6 and (
                    withdrawn_body in norm_spot_text(q.get('evidence_text', ''))
                    or norm_spot_text(q.get('evidence_text', '')) in withdrawn_body
                )
                if q['quote_id'] in matched_src_eids or (q_bk != 'UNKNOWN' and q_bk in w_bkeys) or ev_match:
                    q['status'] = 'cancelled'
                    q['version'] += 1
                    q['updated_message_id'] = mid
                    if state.get('focus_quote_id') == q['quote_id']:
                        state['focus_quote_id'] = None
                    w_cancelled_quotes.append(copy.deepcopy(q))
                    w_cancelled_items.append(copy.deepcopy(q))
                    target_quote_ids.append(q['quote_id'])
                    _link_message_entity(state, mid, q['quote_id'])
            for inq in _active_inquiries(state):
                if withdrawal_ids and (not _lot_is_referenced(inq, withdrawal_ids) or _is_focus_closed(state, inq)):
                    continue
                i_bk = _bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name'))
                if inq['inquiry_id'] in matched_src_eids or (
                    i_bk != 'UNKNOWN' and i_bk in w_bkeys and (not w_quotes or not w_cancelled_quotes or message.get('message_direction') == 'sent')
                ):
                    inq['status'] = 'cancelled'
                    inq['version'] += 1
                    inq['updated_message_id'] = mid
                    if state.get('focus_inquiry_id') == inq['inquiry_id']:
                        _set_focus(state, None)
                    w_cancelled_items.append(copy.deepcopy(inq))
                    target_inquiry_ids.append(inq['inquiry_id'])
                    _link_message_entity(state, mid, inq['inquiry_id'])
        if rep is not None:
            seg_w = rep.open_line(norm_raw)
            rep.gate('WITHDRAW', speech_act='CANCEL_INTENT')
            seg_w.add_consumed(0, min(len(norm_raw), 14), 'confirm', '[withdraw msg]')
            rep.finish_message()
        state['version'] += 1
        _seal_prior_deals(state, prior_deal_snaps, allow_withdraw=True)
        _refresh_deal_results(state, deal_results)
        _refresh_deal_results(state, w_withdrawn)
        _compact_spot_state(state, current_mid=mid, for_wire=False)
        has_w_match = bool(w_deals or w_cancelled_quotes or target_inquiry_ids)
        return _format_spot_output(
            state,
            message,
            processing_status='needs_clarification' if issues else 'ok',
            intents=['CANCEL'],
            quote_results=w_cancelled_quotes,
            amendment_results=[],
            deal_results=deal_results,
            withdrawn_results=w_withdrawn,
            message_items=w_cancelled_items,
            shorthands=[],
            issues=issues,
            attr_level='L1_EXPLICIT_BOND' if has_w_match else 'NONE',
            attr_reason='撤回先发消息（[withdraw msg]）',
            target_inquiry_ids=list(dict.fromkeys(target_inquiry_ids)),
            target_quote_ids=list(dict.fromkeys(target_quote_ids)),
            gate_reasons=['WITHDRAW'],
            gated_only=True,
        )

    # 2. 非现券语料过滤（资金质押回购指令、验券折扣清单）
    if is_non_spot_message(norm_raw):
        if rep is not None:
            rep.open_line(norm_raw)
            rep.close_line('IGNORED')
            rep.finish_message()
        state['version'] += 1
        _seal_prior_deals(state, prior_deal_snaps, allow_withdraw=False)
        return _format_spot_output(
            state,
            message,
            processing_status='ignored_non_spot',
            intents=['IGNORE_NON_SPOT'],
            quote_results=[],
            amendment_results=[],
            deal_results=[],
            message_items=[],
            shorthands=[],
            issues=[],
            attr_level='NONE',
            attr_reason='识别为资金质押回购/验券折扣语料，非现券买卖行情',
            target_inquiry_ids=[],
            target_quote_ids=[],
        )

    # 3. 提取正式成交明细与首次/二次成交确认单
    ticket_positions = []
    issue_start = len(issues)
    deals, after_deals_text = parse_deal_tickets(
        norm_raw,
        message_direction=message.get('message_direction'),
        identity_profile=identity_profile,
        ticket_positions=ticket_positions,
        ticket_issues=issues,
        **_ticket_institutions(message),
    )
    if deals and ticket_positions[0]:
        after_deals_text = _receipt_transcript(after_deals_text, deals[0], ticket_positions[0])
    supplement_rows = set()
    for index in range(1, len(ticket_positions)):
        between = after_deals_text[ticket_positions[index - 1]:ticket_positions[index]]
        if (re.search(r'(?:补|更正|修改|变更|修正)[^\n]{0,12}(?:要素|户名|产品|账户)', between)
                and not _AMEND_REFUSAL.search(between) and not CONDITIONAL_RE.search(between)):
            supplement_rows.add(index)
    before_ticket, after_deals_text = _ticket_product_prefixes(after_deals_text, ticket_positions)
    # 单据位置是 norm_raw 坐标，产品证据在原文上查找，须先映回原文。
    raw_ticket_positions = _map_ticket_offsets(raw_text, norm_raw, ticket_positions) if deals else []
    stale_offer = not deals and _stale_offer_reply(state, message, reference, norm_raw)
    if stale_offer:
        issues.append({'message_id': mid, 'code': 'REFERENCE_TARGET_CONFLICT'})
        gate_reasons.append('NO_TARGET')
        state['sources'][mid]['invalid_terms'] = True
        intents.append('CHAT')
        attribution_records.append(('UNRESOLVED', '所引消息的报价已更新，不能自动接受新价量'))
    routed_edit = not deals and not stale_offer and _route_spot_edit(
        state, message, reference, norm_raw, intents, deal_results, amendment_results, message_items,
        target_inquiry_ids, issues, gate_reasons, attribution_records,quote_results,target_quote_ids,
    )
    collective = stale_offer or routed_edit or (not deals and _collective_action(
        state, message, reference, norm_raw, intents=intents, deal_results=deal_results,
        amendment_results=amendment_results, current_items=message_items, target_ids=target_inquiry_ids,
        target_quote_ids=target_quote_ids, issues=issues, gates=gate_reasons, attribution=attribution_records,
        quote_results=quote_results,
    ))
    followup = _deal_term_followup(state, message, norm_raw) if not deals and state.get('deals') and not collective else None
    if collective:
        after_deals_text, hints = '', None
    elif followup:
        did, gate, detail = followup
        gate_reasons.append(gate)
        state['sources'][mid]['deal_terms_reference'] = did
        if gate=='DEAL_TERMS_REVIEW':
            issues.append({'message_id':mid,'code':'DEAL_TERMS_REVIEW','target_ref':did})
        attribution_records.append(('L5_TEMPORAL_FOCUS', f'成交 {did} {detail}'))
        intents.append('CHAT')
        after_deals_text, hints = '', None
    elif not deals and state.get('deals'):
        if '\n' in after_deals_text:
            lines = [line.strip() for line in after_deals_text.splitlines() if line.strip()]
            if len(lines) >= 2 and all(_PRODUCT_CHANGE_RE.search(line) and (
                    _PRODUCT_LABEL_RE.search(line)
                    or re.match(
                        r'^(?:请|麻烦|帮我|把|将)?'
                        r'(?:(?:本方|我方|我司|本司|对方|对手方?|交易对手方?|你方|贵方|买方|买入方|卖方|卖出方)?(?:产品(?:户|账户)?|账户|户名|户|机构)'
                        r'|(?:改|修改|更改|变更|调整|更正|换)?(?:成交)?(?:清算|交割|结算|量|数量|面额|面值|金额|净价|全价|价格|价|收益率|利率|方向|行权|到期|债券|券码|标的|简称|对手机构|交易机构))',
                        line,
                    )
            ) for line in lines):
                after_deals_text = re.sub(
                    r'\r?\n(?:[ \t]*\r?\n)*',
                    lambda m: ',' + ' ' * (len(m.group(0)) - 1),
                    after_deals_text,
                )
        dialogue = _deal_product_dialogue(state, message, norm_raw, reference, pending_product_question, issues)
        if dialogue is not None:
            after_deals_text = ''
            gate_reasons.append('DEAL_PRODUCT_DIALOGUE')
            if dialogue:
                target, updates = dialogue
                evidence = _deal_products(message, updates, target, issues)
                if updates and _apply_deal_amendment(
                    state, target, message, amendment_results, attribution_level='L2_REPLY_REFERENCE',
                    product_evidence=evidence, **updates,
                ):
                    deal_results.append(copy.deepcopy(target))
                    message_items.append(copy.deepcopy(target))
                    intents.append('DEAL_AMEND')
                    attribution_records.append(('L2_REPLY_REFERENCE', '按唯一成交和问户侧更新产品'))
            elif state.get('pending_deal_product_question'):
                attribution_records.append(('L2_REPLY_REFERENCE', '询问原成交产品，等待对应方答复'))
        elif _is_pure_ack(norm_raw) and len(state['seen_message_ids']) >= 2:
            # “你看下”等请对方考虑的话不算新的上文，回溯到被请考虑的修改。
            prev_mid = next((m for m in reversed(state['seen_message_ids'][:-1]) if not _is_consider_request(
                str((state['sources'].get(m) or {}).get('raw_text') or ''))), '')
            previous = state['sources'].get(prev_mid) or {}
            recent = [d for d in _live_deals(state) if (d.get('last_revision') or {}).get('source_message_id') == prev_mid
                      and _deal_on_message_day(state, d, message)]
            group_revision = set(previous.get('group_revision_ids') or ())
            recent_ids = {d['deal_id'] for d in recent}
            if (recent and (len(recent) == 1 or group_revision == recent_ids)
                    and previous.get('message_direction') != message.get('message_direction')
                    and (not (reference['has_reference'] or message.get('target_quote_id'))
                         or recent_ids <= {d['deal_id'] for d in _reply_deals(state, message)})):
                for amended in recent:
                    _confirm_deal_revision(state, amended, mid)
                after_deals_text = ''
                intents.append('ACK')
                gate_reasons.append('DEAL_REVISION_CONFIRMED')
    allocation_parties = set()
    after_deals_text, allocations = _receipt_details(after_deals_text, deals, allocation_parties)
    for key in ('pending_deal_amend_id', 'amendment_receipt_id'):
        previous = _deal_by_id(state, state.get(key))
        if previous and not _deal_on_message_day(state, previous, message):
            state.pop(key, None)
            if key == 'pending_deal_amend_id':
                state.pop('pending_deal_product_role', None)
    pending_before = state.get('pending_deal_amend_id')
    if not deals or reference['has_reference']:
        state.pop('amendment_receipt_id', None)
    blocked_row = None
    # 以解析出的完整转让单据计数，不按换行数拆单。汇总、补要素和改量指令继续走原路径。
    independent = {i for i, d in enumerate(deals) if d.get('confirmation_stage') == 'broker_ticket'
                   and d.get('seller_raw') and d.get('buyer_raw') and d.get('volume_wan') and not d.get('amend_only')}
    # 否定的改单行不会成为成交候选，但它已明确指向被引原单。另一张独立新单
    # 不应继承该引用。只认同一行内的否定、改口、原券码及转让标识，普通否定语无效。
    separate_reply = False
    if len(independent) == 1 and reference['has_reference'] and _AMEND_REFUSAL.search(after_deals_text):
        prior = (_reply_targets_deal(state, message) or {}).get('fields') or {}
        code = str(prior.get('bond_code') or '').split('.')[0]
        single = deals[next(iter(independent))]
        if code and single.get('bond_code') and not _deal_bond_same(prior, single):
            separate_reply = any(
                _AMEND_REFUSAL.search(row) and _TICKET_CORRECTION_RE.search(row)
                and _TICKET_TRANSFER.search(row) and _ticket_has_code(row)
                and re.search(r'(?<![0-9])' + re.escape(code) + r'(?![0-9])', row)
                for row in after_deals_text.splitlines()
            )
    # 先用原成交尚未被本轮写回的要素确定竞争关系。不同产品均可改，但同文中与原户相符的
    # 完整回单优先于另一张仅券向量价相同的单；交换两行的先后不能改变分配。
    owners = {}
    seen_legs = set()
    groups = []
    created = {}
    if len(independent) > 1:
        legs = {i: dict(deals[i]) for i in independent if not deals[i].get('direction_conflict')}
        for leg in legs.values():
            _map_ticket_parties(leg, identity_profile)
        groups = _ticket_groups_at_start(state, message, legs, supplement_rows=supplement_rows)
        referenced_deals = {d['deal_id'] for d in _reply_deals(state, message)}
        rankings = {}
        unchanged = {}
        for old in _live_deals(state):
            did, original = old['deal_id'], old['fields']
            if did not in referenced_deals and not _deal_on_message_day(state, old, message):
                continue
            scores = {}
            for i, leg in legs.items():
                if (_agreement_conflict(original, leg) or not _ticket_identity_matches(original, leg)
                        or not _amendment_name_matches(original, leg)
                        or _opposite_institution_conflict(original, leg, message)):
                    continue
                same_number = bool(leg.get('agreement_no') and leg['agreement_no'] == original.get('agreement_no'))
                same_size = _num_close(original.get('volume_wan'), leg.get('volume_wan'))
                if not same_size and did not in referenced_deals and did != pending_before:
                    continue
                product_match = not _ticket_product_conflict(original, leg)
                scores[i] = (same_number, same_size, product_match)
                if same_size and product_match:
                    literal = bool(leg.get('evidence_text') and old.get('evidence_text') == leg['evidence_text'])
                    same_account = any(original.get(k) and leg.get(k)
                                       for k in ('our_account_raw', 'counterparty_account_raw'))
                    if literal or same_account:
                        unchanged.setdefault(i, {})[did] = (same_number, literal)
            if scores:
                rankings[did] = scores
        # 同批同要素时优先核完产品户唯一一致的回单。原户也重复时，只用整行完全一致的
        # 证据作消歧，不能单凭项号认领另一笔；余下单据才可依据唯一目标改户。
        exact = {}
        for i, matches in unchanged.items():
            strongest = max(matches.values())
            ids = [did for did, score in matches.items() if score == strongest]
            if len(ids) == 1:
                exact[i] = ids[0]
        for did, scores in rankings.items():
            available = {i: score for i, score in scores.items() if i not in exact or exact[i] == did}
            best = max(available.values(), default=None)
            rows = {i for i, score in available.items() if score == best}
            if (len(rows) > 1 and not best[2] and len({
                    (_product_key(legs[i].get('our_account_raw')), _product_key(legs[i].get('counterparty_account_raw')))
                    for i in rows}) > 1):
                rows.clear()
                issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT',
                               'target_ref': did, 'source': 'deal_terms',
                               'reason': '多张完整单据对应不同产品，无法唯一确定改户目标，保留原单并逐笔核对新单'})
            owners[did] = rows
    grouped = {i: order for order, indexes, *_ in groups for i in indexes}
    for index, d in enumerate(deals):
        # 处理原文中位于本张单据之前的更正，此时“上一笔”不能指向尚未入账的新单。
        for line in before_ticket.get(index, ()):
            handled = _consume_strict_deal_amend_utterance(
                state, message, line, amendment_results=amendment_results, deal_results=deal_results,
                current_items=message_items, intents=intents, attribution_records=attribution_records,
                seg_rec=rep.open_line(line) if rep is not None else None, issues=issues, gate_reasons=gate_reasons,
            )
            if not handled and not (_AMEND_REFUSAL.search(line) or CONDITIONAL_RE.search(line)):
                issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
                gate_reasons.append('DEAL_LOCKED')
            if rep is not None:
                rep.close_line()
        if d.get('amend_only'):
            row = ticket_positions[index]
            if row == blocked_row:
                continue
            if not index or ticket_positions[index - 1] != row:
                end = index + 1
                while end < len(deals) and ticket_positions[end] == row:
                    end += 1
                if not _short_amendment_targets_unique(state, message, deals[index:end]):
                    blocked_row = row
                    issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
                    continue
        separate = (len(independent) > 1 or separate_reply) and index in independent
        reserved = set()
        if separate:
            if d.get('leg_no') is not None and d.get('evidence_text'):
                key = (d['leg_no'], d['evidence_text'])
                if key in seen_legs:
                    continue
                seen_legs.add(key)
            used = state.get('message_quote_links', {}).get(mid, ())
            reserved = {did for did, rows in owners.items() if index not in rows or did in used}
        previous_count = len(deal_results)
        _ingest_deal_ticket(
            state,
            d,
            message,
            deal_results,
            message_items,
            intents,
            target_inquiry_ids,
            attribution_records,
            amendment_results,
            issues,
            ticket_start=raw_ticket_positions[index],
            ticket_end=raw_ticket_positions[index + 1] if index + 1 < len(raw_ticket_positions) else None,
            separate_legs=separate, reserved=reserved,
            supplement=index in supplement_rows, group_order=grouped.get(index),
        )
        if index in grouped and len(deal_results) == previous_count + 1:
            created[index] = _deal_by_id(state, deal_results[-1].get('deal_id'))
        if rep is not None and len(deal_results) > previous_count:
            rep.deal_lines.append({
                'deal_id': deal_results[-1]['deal_id'],
                'evidence_text': deal_results[-1].get('evidence_text') or '',
            })
    _confirm_ticket_groups(state, message, groups, created, target_inquiry_ids)
    if allocations:
        _attach_receipt_allocations(state, message, allocations, allocation_parties, deals, deal_results, message_items,
                                    amendment_results, issues)
    for issue in issues[issue_start:]:
        issue.setdefault('message_id', mid)
        if issue.get('code') in ('DEAL_AMEND_CONFLICT', 'DEAL_AMEND_TARGET_CONFLICT'):
            gate_reasons.append('DEAL_AMEND_CONFLICT')
    state.pop('amendment_receipt_id', None)

    # 明示的成交分句先与独立盘口、后续另一项报价拆开。不能将成交价交给报价提取器。
    after_deals_text, blocked_trade = _trade_clause_gate(after_deals_text)
    if blocked_trade:
        gate_reasons.append(blocked_trade)
        if blocked_trade == 'INVALID_OFFER_TERMS':
            issues.append({'message_id': mid, 'code': blocked_trade})
    reported_deal, after_deals_text = _priced_deal_statement(after_deals_text, state)
    trade_offer = _AT_TRADE_OFFER.search(after_deals_text)
    if '成交' in after_deals_text and '\n' not in after_deals_text and not trade_offer:
        # 仅点名标的的市场成交参考不构成新盘口。含独立报价的复合句继续逐段处理。
        reference_prices = []
        rest = _mask_market_trades(after_deals_text, reference_prices)
        if reference_prices and not re.search(r'[/]|中债|中证|估值|买|卖|出|收|报|给|bid|ofr|offer|\d\.\d', rest, re.I):
            notices.append({'code': 'MARKET_TRADE_REFERENCE', 'yield_pct': reference_prices[0]})
            state['sources'][mid]['reference_price_only'] = True
            gate_reasons.append('MARKET_TRADE_REFERENCE')
            after_deals_text = ''

    if not deals and _quote_reference_conflict(state, message, reference, after_deals_text):
        reason = '消息中的券码、市场或期次与引用报价不符，未修改原询价'
        issues.append({'message_id': mid, 'code': 'BOND_REFERENCE_CONFLICT', 'reason': reason})
        gate_reasons.append('BOND_REFERENCE_CONFLICT')
        attribution_records.append(('UNRESOLVED', reason))
        after_deals_text, hints = '', None

    # 补齐在谈标的也必须在解析新报价前完成。冲突时不凭新券码另建空单。
    if not deals and after_deals_text and '\n' not in after_deals_text:
        completion = _complete_order_name(state, message, reference, after_deals_text.strip())
        if completion is not None:
            if completion:
                target_inquiry_ids.append(completion['inquiry_id'])
                message_items.append(copy.deepcopy(completion))
                intents.append('BOND_NAME_COMPLETED')
                attribution_records.append(('L1_EXPLICIT_BOND', '同券补名，原询价价量不变'))
            else:
                issues.append({'message_id': mid, 'code': 'BOND_REFERENCE_CONFLICT'})
                gate_reasons.append('DEAL_LOCKED' if _unique_amend_deal(state, message) else 'NO_TARGET')
                attribution_records.append(('UNRESOLVED', '无法核实为同一只在谈债券，未迁移交易要素'))
            after_deals_text, hints = '', None

    # 在匹配历史别名、恢复价格尾数之前处理整条券名，不能把纯标的登记为空行情。
    name_only = (_single_name_evidence(after_deals_text) if after_deals_text and not deals
                 and not reported_deal and message.get('message_direction') == 'received' else None)
    if name_only:
        completed, linked = _complete_counter_bond(state, message, reference, name_only)
        if completed:
            quote_results.append(copy.deepcopy(completed))
            target_quote_ids.append(completed['quote_id'])
            message_items.extend(copy.deepcopy([completed, *linked]))
            target_inquiry_ids.extend(i['inquiry_id'] for i in linked)
            intents.append('BOND_NAME_COMPLETED')
            attribution_records.append(('L1_EXPLICIT_BOND', '同一报价方补全上轮唯一券名，原报价价量不变'))
        elif any(_deal_bond_same(d['fields'], name_only) and _deal_on_message_day(state, d, message)
                 for d in _live_deals(state)):
            gate_reasons.append('DEAL_LOCKED')
            name_only = None
        after_deals_text = ''

    # 4. 提取结构化私域行情（单条或批量 2~33 条）
    if after_deals_text:
        after_deals_text = _split_multi_bond_lines(after_deals_text, state)
    q_seg_log: list[dict] | None = [] if rep is not None else None
    wrapped_quote = (_wrapped_counter_quote(after_deals_text)
                     if after_deals_text and not deals and message.get('message_direction') == 'received' else None)
    if wrapped_quote:
        market_quotes, remaining_utterance = [wrapped_quote], ''
        if q_seg_log is not None:
            q_seg_log.append({'line_no': 1, 'text': after_deals_text, 'span': (0, len(after_deals_text)),
                              'status': 'PARSED', 'quote_index': 0})
    else:
        market_quotes, remaining_utterance = (
            parse_market_quotes(after_deals_text, segment_log=q_seg_log) if after_deals_text else ([], '')
        )
    lot_bonds = set()
    if not market_quotes and not deals and not reference.get('has_reference') and not message.get('target_quote_id'):
        simple, lot_bonds = _short_quote_lots(remaining_utterance)
        if lot_bonds and message.get('message_direction') == 'received':
            # 多档简式报价先整体入行情簿，不能让首档刚写入的锚点把同券后续档变成询价。
            market_quotes = [q for _, q in simple]
            posted = {line for line, _ in simple}
            sides = {q['quote_side'] for q in market_quotes}
            remainder = []
            for ln in remaining_utterance.splitlines():
                if ln in posted:
                    continue
                # 仅重申本批同一方向的说明行没有独立标的、价量或定向动作。
                if (not re.search(r'\d', ln) and not _LOT_ACTION_RE.search(ln)
                        and not QUESTION_MARKER_RE.search(ln) and not _bond_mention_starts(ln, state)
                        and sides == {_detect_direction(ln, 'received', identity_profile=identity_profile)[1]}):
                    continue
                remainder.append(ln)
            remaining_utterance = '\n'.join(remainder)
    is_sent = message.get('message_direction') == 'sent'
    sent_bonds = []
    if is_sent and market_quotes:
        wrapped = _wrapped_sent_inquiry(market_quotes, after_deals_text, remaining_utterance)
        if wrapped:
            market_quotes, remaining_utterance = [], wrapped
            if q_seg_log is not None:
                q_seg_log.clear()
        # 本方转发只识别券信息。单边口语指令和独立的尾句仍按原来的询价规则处理。
        converted_lines = []
        for mq in market_quotes:
            if is_formatted_market_quote(mq, market_quotes, after_deals_text):
                sent_bonds.append(mq)
            else:
                converted_lines.append(_short_form_quote_to_utterance(mq))
        market_quotes = []
        if converted_lines:
            if q_seg_log is not None and not sent_bonds:
                q_seg_log.clear()
            remaining_utterance = '\n'.join(x for x in [remaining_utterance, *converted_lines] if x and x.strip())
    if rep is not None and q_seg_log:
        rep.quote_lines.extend(q_seg_log)
    batch_qids = []
    last_ingested_quote = None
    proposal_quotes = []
    quote_keys = [(_bond_key(q.get('bond_code'), q.get('bond_name')), q.get('market')) for q in market_quotes]
    # 多券盘口按每行核对引用和在谈目标。没有授权的行只入行情簿。
    market_sheet = (len({key for key in quote_keys if key[0] != 'UNKNOWN'}) > 1
                    and any(is_formatted_market_quote(q, market_quotes, after_deals_text) for q in market_quotes))
    directed_ids = _lot_reference_ids(message, reference) if market_sheet else set()
    for mq, quote_key in zip(market_quotes, quote_keys):
        proposal = mq.pop('_directed_proposal', '')
        directed = bool(directed_ids) and any(
            _lot_is_referenced(item, directed_ids)
            and _inquiry_matches_bond(item, mq.get('bond_code'), mq.get('bond_name'), mq.get('market'))
            for group in ('inquiries', 'quotes') for item in state[group]
        )
        multi_lot = quote_key[0] != 'UNKNOWN' and quote_keys.count(quote_key) > 1
        passive = market_sheet and not (proposal or directed)
        request = _market_reply_to(state, mq) if passive and not (multi_lot or directed_ids) else None
        q_ent = _ingest_market_quote(
            state,
            mq,
            message,
            quote_results,
            amendment_results,
            message_items,
            intents,
            target_inquiry_ids=target_inquiry_ids,
            target_fuzzy_inquiry_ids=target_fuzzy_inquiry_ids,
            multi_lot=multi_lot,
            independent_market=passive and not request,
            market_reply_to=request,
        )
        last_ingested_quote = q_ent
        for side, leg in (q_ent['fields'].get('market_prices') or {}).items():
            if leg.get('risk'):
                issues.append(
                    {
                        'source': 'quote_price',
                        'code': leg['risk'],
                        'field': side + '_price',
                        'target_ref': q_ent['quote_id'],
                        'quote_id': q_ent['quote_id'],
                        'side': side,
                        'reason': _PRICE_RISK_TEXT[leg['risk']],
                    }
                )
        if proposal:
            proposal_quotes.append((proposal, q_ent))
        batch_qids.append(q_ent['quote_id'])
        target_quote_ids.append(q_ent['quote_id'])

    # F-C 的残余行和规则识别使用同样的收发边界。
    if isinstance(hints, dict) and hints.get('extra_quote_lines') and not name_only:
        residual_nos = {int(item['line_no']) for item in (q_seg_log or []) if item.get('status') == 'RESIDUAL' and item.get('line_no') is not None}
        allow_all_extra = not bool(q_seg_log)
        for eq_item in sorted(hints.get('extra_quote_lines') or [], key=lambda x: str((x or {}).get('source_patch_id') or '')):
            if not isinstance(eq_item, dict):
                continue
            sp_id = str(eq_item.get('source_patch_id') or '')
            lno = eq_item.get('line_no')
            if not allow_all_extra and residual_nos and (lno not in residual_nos):
                if rep is not None:
                    rep.record_hint_result(sp_id, False, 'ignored:LINE_NOT_RESIDUAL')
                continue
            code_c, mkt_c = split_code_market(str(eq_item.get('bond_code') or '')) if eq_item.get('bond_code') else (None, None)
            if is_sent:
                sent_bonds.append({'bond_code': code_c, 'market': mkt_c, 'bond_name': eq_item.get('bond_name')})
                if rep is not None:
                    rep.record_hint_result(sp_id, True, 'applied')
                continue
            q_extra = _default_quote_fields(
                bond_code=code_c,
                market=mkt_c,
                bond_name=eq_item.get('bond_name'),
                quote_side=eq_item.get('side') or ('bilateral' if (eq_item.get('bid_yield_pct') is not None and eq_item.get('ofr_yield_pct') is not None) else ('bid' if eq_item.get('bid_yield_pct') is not None else 'ofr')),
                bid_yield_pct=eq_item.get('bid_yield_pct'),
                ofr_yield_pct=eq_item.get('ofr_yield_pct'),
                bid_volume_wan=eq_item.get('bid_volume_wan'),
                ofr_volume_wan=eq_item.get('ofr_volume_wan'),
                yield_pct=eq_item.get('ofr_yield_pct') if eq_item.get('ofr_yield_pct') is not None else eq_item.get('bid_yield_pct'),
                volume_wan=eq_item.get('ofr_volume_wan') if eq_item.get('ofr_volume_wan') is not None else eq_item.get('bid_volume_wan'),
            )
            q_extra['evidence_text'] = str(eq_item.get('evidence') or '')
            if _detect_direction(q_extra['evidence_text'], 'received', identity_profile=identity_profile)[1] == q_extra['quote_side']:
                q_extra['side_source'] = 'explicit'
            q_ent_ex = _ingest_market_quote(
                state,
                q_extra,
                message,
                quote_results,
                amendment_results,
                message_items,
                intents,
                target_inquiry_ids=target_inquiry_ids,
                target_fuzzy_inquiry_ids=target_fuzzy_inquiry_ids,
            )
            batch_qids.append(q_ent_ex['quote_id'])
            target_quote_ids.append(q_ent_ex['quote_id'])
            if rep is not None:
                rep.record_hint_result(sp_id, True, 'applied')

    bond_mentions = _remember_sent_bonds(state, message, sent_bonds) if sent_bonds else []
    if bond_mentions:
        attribution_records.append(('L1_EXPLICIT_BOND', '本方转发仅提取债券身份'))
    if len(batch_qids) >= 2:
        state['recent_batch_quote_ids'] = batch_qids
        cand_fids = [q.get('parent_fuzzy_inquiry_id') for q in quote_results if q.get('parent_fuzzy_inquiry_id')]
        if cand_fids:
            attribution_records.append(('L1_CANDIDATE_QUOTE', f"响应模糊询盘 {cand_fids[0]} 的批量候选报价 ({len(batch_qids)}只)"))
        else:
            attribution_records.append(('NEW_ENTITY', f'批量格式化 {len(batch_qids)} 条现券私域行情'))
    elif len(batch_qids) == 1:
        pfid = last_ingested_quote.get('parent_fuzzy_inquiry_id') if last_ingested_quote else None
        b_label = f"{quote_results[0]['fields'].get('bond_code') or ''} {quote_results[0]['fields'].get('bond_name') or ''}".strip()
        if pfid:
            sfi_cat = next((fz['fields'].get('category') for fz in state.get('fuzzy_inquiries', []) if fz['fuzzy_inquiry_id'] == pfid), '')
            attribution_records.append(('L1_CANDIDATE_QUOTE', f"响应模糊询盘 {pfid}({sfi_cat}) 的候选报价 {b_label}"))
        else:
            attribution_records.append(('L1_EXPLICIT_BOND', f"格式化现券行情 {b_label}"))

    same_msg_quote = last_ingested_quote if len(batch_qids) == 1 else None
    # 多券行情里的独立定向提议归属它所在的券行。后续普通盘口刷新不能抢走提议。
    if (len(batch_qids) > 1 and len(proposal_quotes) == 1
            and message.get('message_direction') == 'received'
            and remaining_utterance.strip().rstrip('!。~').strip() == proposal_quotes[0][0]):
        same_msg_quote = proposal_quotes[0][1]
    same_msg_anchor = None
    if same_msg_quote is not None:
        ak = _field_anchor_key(state, same_msg_quote['fields'])
        same_msg_anchor = state['bond_anchors'].get(ak) if ak else None
    elif bond_mentions:
        same_msg_anchor = _sent_bond_anchor(state, message)

    if reported_deal:
        _record_priced_deal(state, message, reported_deal, reference, same_msg_quote, deal_results,
                            message_items, target_inquiry_ids, issues)
        notices.append({'code': 'STATED_DEAL_PRICE', 'terms': reported_deal})
        if 'DEAL_REPORT' not in intents:
            intents.insert(0, 'DEAL_REPORT')
        attribution_records.append(('L1_EXPLICIT_BOND' if reported_deal.get('bond_code') else 'UNRESOLVED',
                                    '独立明价成交，按明示收益率记录，缺少必要要素时待核'))

    # 5. 解析剩余口语询价/议价/非标数字/改价改量/户名交割补充
    if remaining_utterance:
        _process_utterance_text(
            state,
            remaining_utterance,
            message,
            quote_results=quote_results,
            amendment_results=amendment_results,
            deal_results=deal_results,
            fuzzy_results=fuzzy_results,
            current_items=message_items,
            shorthands=shorthands,
            intents=intents,
            issues=issues,
            attribution_records=attribution_records,
            target_inquiry_ids=target_inquiry_ids,
            target_quote_ids=target_quote_ids,
            target_fuzzy_inquiry_ids=target_fuzzy_inquiry_ids,
            same_message_quote=same_msg_quote,
            same_message_anchor=same_msg_anchor,
            lot_bonds=lot_bonds,
            reference=reference,
            gate_reasons=gate_reasons,
            notices=notices,
            report_ctx=rep,
            hints=hints,
            identity_profile=identity_profile,
        )

    # S2 / FR-06.1：格式化、口语和补充行全部入簿后再判断本轮是否只有一个定向报价。
    recap = not is_sent and _same_bond_quote_recap(quote_results, norm_raw)
    # 同一消息可以有回单和另一券的定向推券。只用后一段判定报价资格，不继承回单的量、清算及双方。
    separate = False
    if not is_sent and len(quote_results)==1:
        fragment = (quote_results[0].get('evidence_text') or '').strip()
        separate = bool(_INDEPENDENT_OFFER.search(fragment))
    if ((len(quote_results) == 1 or recap) and not (reported_deal or trade_offer or name_only)
            and (separate or not (deals or deal_results))
            and not is_sent and not issues and not gate_reasons):
        quote = quote_results[-1]
        qf = quote['fields']
        tail = remaining_utterance if market_quotes else ''
        eval_message = message
        if separate:
            eval_message = dict(message,raw_text=fragment)
            if re.fullmatch(r'[\s,，。]*(?:能接|能收|可收|能出|可以接|可以收|能拿|要|能要)(?:吗|么)?[？?！!。]*',tail.strip()):
                tail = ''
        if (quote.get('status') == 'active' and not quote.get('parent_fuzzy_inquiry_id')
                and _is_counter_directed_single_quote(state, eval_message, qf, tail, wrapped=bool(wrapped_quote or recap))):
            live = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)
                    and _inquiry_matches_bond(i, qf.get('bond_code'), qf.get('bond_name'), qf.get('market'))
                    and not _opposite_counter_proposal(i, qf)]
            updated = any(quote['quote_id'] in i.get('related_quote_ids',()) for i in state['inquiries']
                          if i['inquiry_id'] in target_inquiry_ids)
            if (not updated and (separate or not (live or target_inquiry_ids))
                    and not (reference.get('has_reference') or message.get('target_quote_id'))):
                _open_counter_directed_inquiry(
                    state, quote, same_msg_anchor, message, message_items, intents,
                    target_inquiry_ids, attribution_records,
                )
            if any(i['inquiry_id'] in target_inquiry_ids and quote['quote_id'] in i.get('related_quote_ids', ())
                   for i in state['inquiries']):
                quote['directed'] = True

    if trade_offer and not reported_deal and (quote_results or target_inquiry_ids) and not issues:
        notices.append({'code': 'TRADE_PRICE_OFFER'})

    # F-A/F-B 双确认后的高风险新建询价（hints.new_inquiries）
    if (isinstance(hints, dict) and hints.get('new_inquiries') and not reported_deal and not sent_bonds and not name_only
            and 'UNASSIGNED_ACCOUNT' not in gate_reasons):
        is_sent_msg = (message.get('message_direction') or 'received') != 'received'
        for ni_item in sorted(hints.get('new_inquiries') or [], key=lambda x: str((x or {}).get('source_patch_id') or '')):
            if not isinstance(ni_item, dict):
                continue
            sp_id = str(ni_item.get('source_patch_id') or '')
            ni_fields = dict(ni_item.get('fields') or {})
            if not is_sent_msg and any(ni_fields.get(k) is not None for k in ('yield_pct', 'volume_wan', 'our_account_raw', 'settlement_raw')):
                if rep is not None:
                    rep.record_hint_result(sp_id, False, 'ignored:WRONG_SIDE')
                continue
            ni_code, ni_mkt = split_code_market(str(ni_fields.get('bond_code') or '')) if ni_fields.get('bond_code') else (None, None)
            ni_name = ni_fields.get('bond_name')
            existing_ni = next((i for i in reversed(_active_inquiries(state)) if _inquiry_matches_bond(i, ni_code, ni_name)), None)
            if existing_ni is not None:
                ef = existing_ni['fields']
                applied_any = False
                for fk in ('our_direction', 'yield_pct', 'volume_wan', 'counter_yield_pct', 'counter_volume_wan', 'exercise_flag', 'settlement_raw', 'our_account_raw'):
                    if ni_fields.get(fk) is not None and ef.get(fk) is None:
                        ef[fk] = ni_fields[fk]
                        applied_any = True
                if applied_any:
                    _enrich_inquiry_bid_ofr_highlight(existing_ni)
                    existing_ni['version'] += 1
                    existing_ni['updated_message_id'] = mid
                    existing_ni['updated_turn_seq'] = state.get('turn_seq', 0)
                    current_items_ni = copy.deepcopy(existing_ni)
                    message_items.append(current_items_ni)
                    _set_focus(state, existing_ni['inquiry_id'])
                    target_inquiry_ids.append(existing_ni['inquiry_id'])
                    if rep is not None:
                        rep.record_hint_result(sp_id, True, 'applied')
                else:
                    if rep is not None:
                        rep.record_hint_result(sp_id, False, 'ignored:SLOT_ALREADY_SET')
            else:
                inq_id_ni = _alloc_id(state, 'inquiry', 'si')
                ni_dir = ni_fields.get('our_direction') if ni_fields.get('our_direction') in ('bid', 'ofr') else None
                inq_ni = {
                    'inquiry_id': inq_id_ni,
                    'business_quote_id': 'sqi-' + inq_id_ni.split('-', 1)[1],
                    'related_quote_ids': [],
                    'version': 1,
                    'status': 'inquiring' if is_sent_msg else 'negotiating',
                    'created_by_our': is_sent_msg,
                    'our_participated': is_sent_msg,
                    'created_message_id': mid,
                    'updated_message_id': mid,
                    'updated_turn_seq': state.get('turn_seq', 0),
                    'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
                    'source_message_ids': [mid],
                    'counterparty_sender_id': message.get('sender_id') if not is_sent_msg else None,
                    'last_proposer': 'our' if is_sent_msg else 'counter',
                    'fields': {
                        'bond_code': ni_code,
                        'market': ni_mkt,
                        'bond_name': ni_name,
                        'tenor_raw': None,
                        'our_direction': ni_dir,
                        'yield_pct': ni_fields.get('yield_pct') if is_sent_msg else None,
                        'counter_yield_pct': ni_fields.get('counter_yield_pct'),
                        'volume_wan': ni_fields.get('volume_wan') if is_sent_msg else None,
                        'counter_volume_wan': ni_fields.get('counter_volume_wan'),
                        'filled_volume_wan': 0.0,
                        'remaining_volume_wan': ni_fields.get('volume_wan') if is_sent_msg else None,
                        'net_price': None,
                        'full_price': None,
                        'our_price_form': '收益率',
                        'counter_price_form': '收益率',
                        'exercise_flag': ni_fields.get('exercise_flag'),
                        'settlement_raw': ni_fields.get('settlement_raw') if is_sent_msg else None,
                        'our_account_raw': ni_fields.get('our_account_raw') if is_sent_msg else None,
                        'account_allocations': [],
                        'counterparty_institution_raw': message.get('counterparty_name'),
                        'counterparty_institution_from_session': bool(message.get('counterparty_name')),
                        'broker_raw': None,
                        'price_notation': 'ABSOLUTE',
                        'raw_price_token': None,
                        'anchor_yield_pct': ni_fields.get('yield_pct') or ni_fields.get('counter_yield_pct'),
                    },
                }
                enrich_delivery_date_fields(inq_ni['fields'], message.get('message_time'))
                _enrich_inquiry_bid_ofr_highlight(inq_ni)
                state['inquiries'].append(inq_ni)
                message_items.append(copy.deepcopy(inq_ni))
                _set_focus(state, inq_id_ni)
                target_inquiry_ids.append(inq_id_ni)
                _link_message_entity(state, mid, inq_id_ni)
                if ni_code or ni_name:
                    _upsert_bond_anchor(state, bond_code=ni_code, market=ni_mkt, bond_name=ni_name, inquiry_id=inq_id_ni, message_id=mid)
                if 'NEW_INQUIRY' not in intents:
                    intents.append('NEW_INQUIRY')
                if rep is not None:
                    rep.record_hint_result(sp_id, True, 'applied')

    if rep is not None:
        rep.finish_message()

    if name_only and not quote_results:
        bond_mentions = [{k: name_only[k] for k in ('bond_code', 'market', 'bond_name')}]
        if (not name_only['corrected'] and message.get('conversation_type') != 'group'
                and not reference.get('has_reference') and not message.get('target_quote_id')):
            state['sources'][mid].update(designated_bond=bond_mentions[0], dialog_signature=_dialog_signature(message))
    if bond_mentions and set(intents) <= {'ACK', 'CHAT'} and not target_inquiry_ids and not deal_results:
        intents = ['BOND_INFO']
        state['sources'][mid]['bond_info_only'] = True
    elif not intents:
        intents.append('NEW_QUOTE' if market_quotes and quote_results and not target_inquiry_ids and not deal_results else 'CHAT')
    source = state['sources'][mid]
    receipt_ids = source.get('receipt_ids') or {}
    if len(deal_results) + len(receipt_ids) == 1 and not (quote_results or amendment_results or issues):
        # 仅核对的同号回单不在新增成交结果中，也能为下一句重复量提供唯一依据。
        single = deal_results[0] if deal_results else _deal_by_id(state, next(iter(receipt_ids)))
        if (single and single.get('status') in ('matched', 'confirmed')
                and set(intents) <= ({'ACK'} if receipt_ids else {'MATCH_CONFIRM', 'DEAL_REPORT'})
                and not set(target_inquiry_ids).difference({single.get('inquiry_id')})):
            source['single_trade_id'] = single['deal_id']
            source['dialog_signature'] = _dialog_signature(message)
    # 实际新报价、补充及换券会建立自己的上下文。否定、单要素认可或等待不授权下一句裸成交。
    if source.pop('check_take_interruption', False) and set(intents) <= {'CHAT', 'ACK', 'CANCEL'}:
        source['priced_take_blocked'] = True
        gate_reasons.append('HOLD_CHAT')
        if not (quote_results or amendment_results or deal_results or 'CANCEL' in intents):
            target_inquiry_ids.clear()
    # 中间的补量衔接语可能只带焦点询价 ID，尚未写入消息与询价的业务关联。
    if (is_sent and target_inquiry_ids) or (not is_sent and intents in (['ACK'], ['CHAT'])):
        source['dialog_signature'] = _dialog_signature(message)
    if (intents in (['ACK'], ['CHAT']) and not (
            is_sent or issues or target_inquiry_ids or target_quote_ids or deals or source.get('has_reference'))):
        if (intents == ['ACK'] and not ACK_CTX_NEGATION_RE.search(norm_raw)
                and not QUESTION_MARKER_RE.search(norm_raw) and not CONDITIONAL_RE.search(norm_raw)):
            source['unlinked_ack'] = True
        elif state.get('focus_bond_info') and _short_neutral_reply(state, source):
            source['unlinked_comment'] = True
    if pending_before and 'DEAL_AMEND' not in intents and not _is_pure_ack(norm_raw) and not _is_consider_request(norm_raw):
        state.pop('pending_deal_amend_id', None)
    if not state.get('pending_deal_amend_id'):
        state.pop('pending_deal_product_role', None)

    # 会话身份可以先于第一张行情到达，后续无机构列的消息仍受原双方约束。
    if state['inquiries'] or state['quotes'] or state['deals'] or _dialog_institution(message):
        state.setdefault('dialog_parties', {}).update(_dialog_parties(message))
        if _dialog_institution(message):
            state['dialog_counterparty_institution'] = message['counterparty_institution']
    state['version'] += 1
    # 明确改动单笔总量时，旧分摊只保留在修改历史中。新分配未确认前不按旧比例自动分摊。
    for change in amendment_results:
        if change.get('target_type') != 'deal':
            continue
        old, new = change['before_fields'], change['after_fields']
        if (old.get('volume_wan') != new.get('volume_wan') and any(
                len(old.get(key) or ()) > 1 and not new.get(key)
                for key in ('account_allocations', 'counterparty_account_allocations'))):
            issues.append({'message_id': mid, 'code': 'DEAL_ALLOCATION_REQUIRED',
                           'target_ref': change['deal_id'], 'reason': '成交总量已改，请重新确认产品分配'})
    if issues:
        state.setdefault('issues', []).extend(issues)
    _seal_prior_deals(state, prior_deal_snaps, allow_withdraw='CANCEL' in intents)
    _refresh_deal_results(state, deal_results)
    if deal_results:
        _refresh_deal_results(state, message_items)
    supp_ids = list(dict.fromkeys(str(x) for x in (state.pop('_deal_supplements_turn', []) or [])))
    deal_by_id_now = {str(d.get('deal_id')): d for d in (state.get('deals') or []) if d.get('deal_id')}
    deal_supplements = [copy.deepcopy(deal_by_id_now[x]) for x in supp_ids if x in deal_by_id_now]
    _compact_spot_state(state, current_mid=mid, for_wire=False)

    primary_attr_level = attribution_records[0][0] if attribution_records else 'NONE'
    primary_attr_reason = '；'.join(dict.fromkeys(r for _, r in attribution_records if r)) or '无状态变更'
    status = 'needs_clarification' if issues else 'ok'
    if 'DEAL_LOCKED' in gate_reasons:
        notices.append({'message_id': mid, 'code': 'DEAL_LOCKED'})
    # R9: 含 CANCEL 撤单或只被门闩拦下、无其他业务变更的消息均置 gated_only，禁止模型补槽
    gated_only = (
        ('CANCEL' in intents and set(intents) <= {'CANCEL', 'CHAT', 'ACK'})
        or (
            bool(gate_reasons)
            and set(intents) <= {'CHAT', 'ACK'}
            and not (quote_results or amendment_results or deal_results or fuzzy_results)
        )
    )
    reference_info = None
    if reference.get('has_reference'):
        reference_info = {
            'reply_to_message_id': reference.get('ref_message_id'),
            'text_source': reference.get('text_source'),
            'linked_ids': list(reference.get('linked_ids') or [])[:12],
            'diverged': bool(reference.get('diverged')),
        }

    result = _format_spot_output(
        state,
        message,
        processing_status=status,
        intents=intents,
        quote_results=quote_results,
        fuzzy_results=fuzzy_results,
        amendment_results=amendment_results,
        deal_results=deal_results,
        message_items=message_items,
        shorthands=shorthands,
        issues=issues,
        attr_level=primary_attr_level,
        attr_reason=primary_attr_reason,
        target_inquiry_ids=list(dict.fromkeys(target_inquiry_ids)),
        target_quote_ids=list(dict.fromkeys(target_quote_ids)),
        target_fuzzy_inquiry_ids=list(dict.fromkeys(target_fuzzy_inquiry_ids)),
        gate_reasons=list(dict.fromkeys(gate_reasons)),
        gated_only=gated_only,
        notices=notices,
        reference_info=reference_info,
        deal_supplements=deal_supplements,
        bond_mentions=bond_mentions,
        formal_ticket_in_message=bool(deals),
    )
    if (not is_sent and 'STAND_FIRM_NO_NUMBER' in gate_reasons and len(set(target_inquiry_ids))==1
            and not (issues or quote_results or deal_results or amendment_results)):
        # 对手坚持原盘口时只展示仍有效的原档。单独报量缺价不能冲掉双边行情。
        order = _inquiry_by_id(state,target_inquiry_ids[0])
        if order and not _is_focus_closed(state,order) and _inquiry_on_message_day(state,order,message):
            f = order['fields']
            qid = f.get('counter_market_quote_id')
            origin = next((q for q in state['quotes'] if q.get('quote_id')==qid),None)
            if (origin and origin.get('status')=='active' and origin.get('message_direction')=='received'
                    and qid in order.get('related_quote_ids',()) and qid not in _closed_quote_ids(state)
                    and origin.get('sender_id')==message.get('sender_id')
                    and origin.get('updated_message_id')==f.get('counter_market_source_message_id')
                    and f.get('counter_yield_pct') is None and not order.get('firm_counter_yield_pct')
                    and origin['fields'].get('quote_side')=='bilateral'):
                result['quote_results'] = [dict(status='reference',reference_only=True,message_direction='received',
                    source_message_id=origin['updated_message_id'],source_quote_id=qid,quote_id=None,
                    source_quote_version=origin.get('version'),fields=copy.deepcopy(origin['fields']))]
                result['message_analysis'].update(reference_quote_count=1,observation_only=True,
                                                 attribution_reason='对方坚持原盘口，展示本券原档，未改动协商条件')
    if sent_bonds and intents == ['BOND_INFO'] and not (issues or quote_results or deal_results or target_inquiry_ids):
        # 转发的双边盘口是本轮行情资料。只保留本条的真实两侧，不分配业务报价号或授权承价。
        references = [
            dict(status='reference',reference_only=True,message_direction='sent',
                 source_message_id=mid,quote_id=None,evidence_text=row.get('evidence_text'),
                 fields={key:value for key,value in row.items() if key!='evidence_text'})
            for row in sent_bonds if row.get('quote_side')=='bilateral' and row.get('side_source')=='structure'
            and all(row.get(side+'_yield_pct') is not None or row.get(side+'_price_yuan') is not None
                    or (row.get('market_prices') or {}).get(side) for side in ('bid','ofr'))
        ]
        if references:
            # 单独转发时只留资料。能唯一定位同日已参与的询价时，另外提供该询价的盘口对照。
            snapshots=[]
            for book in references:
                f=book['fields']
                related=[o for o in _active_inquiries(state) if not _is_focus_closed(state,o)
                         and (o.get('our_participated') or o.get('created_by_our'))
                         and _inquiry_on_message_day(state,o,message)
                         and _inquiry_matches_bond(o,f.get('bond_code'),f.get('bond_name'),f.get('market'))]
                if len(related)==1:
                    book['reference_inquiry_id']=related[0]['inquiry_id']
                    result['quote_results'].append(book)
                else:
                    snapshots.append({k:v for k,v in f.items() if v is not None and k in (
                        'bond_code','bond_name','market','bid_yield_pct','ofr_yield_pct','bid_price_yuan',
                        'ofr_price_yuan','market_prices','bid_volume_wan','ofr_volume_wan','quote_side')})
            result['message_analysis'].update(reference_quote_count=len(references),
                reference_quotes=snapshots,observation_only=True,attribution_reason='本方转发的市场盘口，只供参考')
            state['conversation_focus'] = dict(stage='reference',ids=[],group_ids=[],
                                                business_date=state['business_date'],message_id=mid)
    return conversation_commit(state, message, result, 'spot', before=state_input)


def is_market_quote_intent(intents, target_inquiry_ids, deal_results) -> bool:
    """只认本轮的行情意图，不把同时指向询价或成交的对话改成纯行情。"""
    if target_inquiry_ids or deal_results:
        return False
    actions = set(intents or ()) - {'ACK', 'CHAT'}
    return bool(actions) and actions <= {'NEW_QUOTE', 'COUNTER_QUOTE'}


def _current_text_exercise_flag(raw_text: str | None) -> str:
    """严格检查当前消息文本自身的报价/格式化成交要素是否含『行权』字样（done/tkn/gvn/给你/点了/好 等无行权字样时返回空）。"""
    if not raw_text:
        return ''
    s = strip_placeholder_noise(norm_spot_text(raw_text))
    if '行权' not in s:
        return ''
    s = re.sub(r'(?:到期日|行权日)\s*[:：]?\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}', ' ', s)
    s = re.sub(r'行权\s*/\s*到期|\(\s*行\s*/\s*到\s*\)', ' ', s)
    s = re.sub(r'--\s*\(\s*\*?\s*[,，]?\s*(?:行权|到期)\s*\)', ' ', s)
    if re.search(r'\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)?\s*\*?%?\s*(?:\(\s*\*?\s*[,，]?\s*)?行权|行权\s*\)?\s*\d+(?:\.\d+)?', s, re.I):
        return '行权'
    return ''


def _current_text_settlement_raw(raw_text: str | None) -> str | None:
    """仅从当前消息原文自身提取清算日期/T+x 表达式（done/tkn/gvn/好 等原文无日期信息时返回 None，绝不继承前文日期）。"""
    if not raw_text:
        return None
    s = strip_placeholder_noise(norm_spot_text(raw_text))
    if not s.strip():
        return None
    s = re.sub(r'(?:到期日|行权日)\s*[:：]?\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}', ' ', s)
    s = re.sub(r'(?<![0-9])\d{1,2}:\d{2}(?::\d{2})?(?![0-9])', ' ', s)
    s = TENOR_TOKEN_RE.sub(' ', s)
    s = BOND_CODE_FULL_RE.sub(' ', s)
    m = SETTLEMENT_DATE_TOKEN_RE.search(s) or SETTLEMENT_TOKEN_RE.search(s)
    if not m:
        return None
    return re.sub(r'\s+', '', m.group(0)).upper()


def _bound_bond_name(raw, code, market):
    """只有相邻的完整代码和简称才能形成名称补充，排除其他行的数字。"""
    candidates = set()
    for line in raw.splitlines():
        matches = list(re.finditer(r'(?<![0-9A-Za-z.])(\d{6,9})(?:\.(IB|SH|SZ|BJ))?(?![0-9A-Za-z.])', line, re.I))
        if len(matches) != 1 or matches[0][1] != code:
            continue
        hit = matches[0]
        if market and hit[2] and market != hit[2].upper():
            continue
        for name in _bond_name_matches(line, NEW_BOND_NAME_RE):
            value = re.sub(r'\(\d{6,9}\)$', '', name[0])
            if any(w in value for w in NEW_BOND_NAME_STOPWORDS):
                continue
            start = name.start()
            end = start + len(value)
            if end <= hit.start() or hit.end() <= start:
                gap = line[end:hit.start()] if end <= hit.start() else line[hit.end():start]
                if re.fullmatch(r'[\s(),:、\-]*', gap):
                    candidates.add(value)
    return next(iter(candidates)) if len(candidates) == 1 else None


def _bind_inquiry_evidence(state, message, target_ids, items, quotes):
    """只补本轮已经确定归属的空字段，不从模型给出的任意子串选择产品或标的。"""
    raw = norm_spot_text(message.get('raw_text') or '')
    if not target_ids or message.get('source_text_complete') is False:
        return
    single = len(set(target_ids)) == 1
    for inq in state.get('inquiries') or ():
        if inq.get('inquiry_id') not in target_ids or _is_focus_closed(state, inq):
            continue
        f = inq['fields']
        patch = {}
        name, code, market = f.get('bond_name'), f.get('bond_code'), f.get('market')
        linked = set(inq.get('related_quote_ids') or ())
        legs = [q for q in quotes if q.get('quote_id') in linked and _inquiry_matches_bond(q, code, name, market)]
        pairs = _named_bond_codes(raw, name) if name else set()
        if name and not code:
            # 先前的简称锚点会遮住券名，此时从原文找同名括号码，不改上游的选券结果。
            if not pairs and name in raw and not ACK_CTX_NEGATION_RE.search(raw):
                pairs = {(a['bond_code'], a.get('market')) for a in (state.get('bond_anchors') or {}).values()
                         if a.get('bond_code') and a.get('bond_name') == name}
                if not any((q.get('fields') or {}).get('bond_code') for q in legs):
                    pairs.clear()
            if len(pairs) == 1:
                digits, suffix = next(iter(pairs))
                if not market or not suffix or suffix == market:
                    patch['bond_code'] = digits
                    if suffix and not market:
                        patch['market'] = suffix
        elif code and not name and single:
            candidate = _bound_bond_name(raw, code.split('.')[0], market)
            if candidate:
                patch['bond_name'] = candidate
        if code and not market and len(pairs) <= 1:
            markets = set(re.findall(r'(?<![0-9A-Za-z.])' + re.escape(code.split('.')[0])
                                     + r'\.(IB|SH|SZ|BJ)(?![0-9A-Za-z])', raw, re.I))
            if len(markets) == 1:
                patch['market'] = next(iter(markets)).upper()
        if len(legs) == 1 and legs[0]['fields'].get('volume_lots') and inq.get('created_message_id') == message['message_id']:
            side = {'bid': 'ofr', 'ofr': 'bid'}.get(f.get('our_direction'))
            lots = legs[0]['fields']['volume_lots'].get(side) or []
            selected = inq.get('selected_quote_lot') or {}
            n = 1
            if (selected.get('quote_id') == legs[0]['quote_id'] and selected.get('version') == legs[0]['version']
                    and selected.get('side') == side):
                n = selected.get('ordinal')
            patch['exercise_flag'] = lots[n-1].get('exercise_flag') if type(n) is int and 1 <= n <= len(lots) else None
        elif not f.get('exercise_flag') and len(legs) == 1:
            leg = legs[0]
            if (leg['fields'].get('exercise_flag') == '行权'
                    and _current_text_exercise_flag(leg.get('evidence_text') or '')):
                patch['exercise_flag'] = '行权'
        sent = message.get('message_direction') == 'sent'
        prefix = '' if sent else 'counter_'
        if (single and not f.get('our_direction') and inq.get('updated_message_id') == message.get('message_id')
                and f.get(prefix + 'volume_wan') is not None and f.get(prefix + 'yield_pct') is not None
                and len(_active_inquiries(state)) == 1 and not quotes
                and not re.search(r'[\n?？]|不|没|如果|要素|你|您', raw)
                and re.search(r'\d', raw)):
            action = _our_deal_word_direction(raw)
            if sent and action:
                patch['our_direction'] = action
            elif action and re.search(r'\d\s*(?:万|亿|[kw])?\s*(?:出|买|卖|收|bid|ofr)|(?:出|卖|买|收|bid|ofr)\s*\d', raw, re.I):
                direction, speaker = _detect_direction(raw, 'received')
                if speaker == action and direction:
                    patch['our_direction'] = direction
        if not patch:
            continue
        f.update(patch)
        for item in items:
            if item.get('inquiry_id') == inq['inquiry_id'] and isinstance(item.get('fields'), dict):
                item['fields'].update(patch)


def _finish_inquiry_direction(state, message, targets, items):
    """仅在已确定的新私聊询价上补方向，保留证据级别。默认方向不等于本方曾在该侧报过价。"""
    if message.get('conversation_type') == 'group' or not targets:
        return
    selected = set(targets)
    for inquiry in state.get('inquiries') or []:
        if (inquiry.get('inquiry_id') not in selected or inquiry.get('created_message_id') != message['message_id']
                or inquiry.get('status') in ('expired', 'cancelled', 'filled')):
            continue
        f = inquiry['fields']
        if f.get('our_direction') in ('ofr', 'bid'):
            continue
        side = f.get('counter_market_quote_side')
        direction = {'ofr': 'bid', 'bid': 'ofr'}.get(side)
        reason = 'counter_quote'
        if not direction and len(selected) == 1:
            raw = str(message.get('raw_text') or '').strip()
            if not (CONDITIONAL_RE.search(raw) or ACK_CTX_NEGATION_RE.search(raw) or '\n' in raw):
                action = _our_deal_word_direction(raw)
                if re.fullmatch(r'(?:\d+(?:万|亿|kw)?\s*)?给(?:你|您)?[了吧啦!！。~～]*', raw, re.I):
                    action = 'ofr'
                if action:
                    direction = action if message.get('message_direction') == 'sent' else {'bid': 'ofr', 'ofr': 'bid'}[action]
                    reason = 'action'
        f['our_direction'] = direction or 'bid'
        f['our_direction_source'] = reason if direction else 'default_bid'
        _enrich_inquiry_bid_ofr_highlight(inquiry)
        for item in items:
            if item.get('inquiry_id') == inquiry['inquiry_id'] and not item.get('deal_id') and item.get('fields'):
                item['fields'].update(f)


def _complete_cash_quantity(terms, raw):
    """已明确价型和完整数量时，仅纯现金价首报或单独改量可以跳过补槽。"""
    form = terms.get('our_price_form')
    field = {'净价': 'net_price', '全价': 'full_price'}.get(form)
    if (not field or terms.get(field) is None or not terms.get('bond_code') or not terms.get('volume_wan')
            or terms.get('our_direction') not in ('bid', 'ofr') or terms.get('our_direction_source') == 'default_bid'
            or terms.get('invalid_volume') or '\n' in raw
            or any(terms.get(k) is not None for k in _OFFER_PRICE_KEYS if k != field)):
        return False
    text = strip_broker_decor(norm_spot_text(raw)).strip(' ，,。!~')
    change = re.fullmatch(rf'(?:{_SIZE_FIELD}\s*(?:改|调整|变更|更正)|改{_SIZE_FIELD})\s*(?:为|成|到|至)?\s*(.+)', text)
    if change:
        quantity = change[1]
    else:
        price = extract_price_form_token(text)
        if (not price or form not in price['raw_token'] or price.get('is_shorthand')
                or not _num_close(price['value'], terms[field])):
            return False
        start, end = price['span']
        text = text[:start] + ' ' + text[end:]
        text = BOND_CODE_FULL_RE.sub(' ', text, count=1)
        if terms.get('bond_name'):
            text = text.replace(terms['bond_name'], ' ', 1)
        text, count = _EXPLICIT_QUOTE_DIR_RE.subn(' ', text)
        if count != 1:
            return False
        quantity = text.strip(' \t(),，')
    amount, _ = parse_amount_expression(quantity, domain='spot')
    return _num_close(amount, terms['volume_wan'])


def _format_spot_output(
    state: dict,
    message: dict,
    *,
    processing_status: str,
    intents: list[str],
    quote_results: list[dict],
    fuzzy_results: list[dict] | None = None,
    amendment_results: list[dict],
    deal_results: list[dict],
    message_items: list[dict],
    shorthands: list[dict],
    issues: list[dict],
    attr_level: str,
    attr_reason: str,
    target_inquiry_ids: list[str],
    target_quote_ids: list[str],
    target_fuzzy_inquiry_ids: list[str] | None = None,
    gate_reasons: list[str] | None = None,
    gated_only: bool = False,
    notices: list[dict] | None = None,
    reference_info: dict | None = None,
    withdrawn_results: list[dict] | None = None,
    deal_supplements: list[dict] | None = None,
    bond_mentions: list[dict] | None = None,
    formal_ticket_in_message: bool = False,
) -> dict:
    now_h = _message_epoch_hours(message.get('message_time'))
    if not deal_results and not gated_only and not issues:
        _bind_inquiry_evidence(state, message, target_inquiry_ids, message_items, quote_results)
    if not gated_only:
        _finish_inquiry_direction(state, message, target_inquiry_ids, message_items)
    current_results = [
        _enrich_inquiry_bid_ofr_highlight(copy.deepcopy(inq))
        for inq in state.get('inquiries', [])
        if inq.get('status') not in ('cancelled', 'expired')
        and (
            now_h is None
            or not isinstance(inq.get('updated_epoch_hours'), (int, float))
            or (now_h - inq['updated_epoch_hours']) <= 18.0
        )
    ]
    final_results = [
        _enrich_inquiry_bid_ofr_highlight(copy.deepcopy(inq))
        for inq in state.get('inquiries', [])
        if inq.get('status') in ('matched', 'partial_filled', 'filled')
        and (
            now_h is None
            or not isinstance(inq.get('updated_epoch_hours'), (int, float))
            or (now_h - inq['updated_epoch_hours']) <= 18.0
        )
    ]
    # 返回行字段齐全，历史行情不重复存两列空的元价，以免挤占会话上下文。
    for quote in quote_results:
        fields = quote.get('fields')
        if fields is not None:
            fields.setdefault('bid_price_yuan', None)
            fields.setdefault('ofr_price_yuan', None)
    business_records = build_business_records(state, current_mid=message.get('message_id'))
    mid_str = str(message['message_id'])
    changes = []
    if intents not in (['DUPLICATE_IGNORED'], ['BOND_NAME_COMPLETED']):
        for q in quote_results:
            changes.append({
                'event_type': 'cancel_quote' if q.get('status') == 'cancelled' else 'quote',
                'quote_id': q.get('quote_id'),
                'version': q.get('version', 1),
                'status': q.get('status'),
            })
        for fz in (fuzzy_results or []):
            changes.append({
                'event_type': 'fuzzy_inquiry',
                'fuzzy_inquiry_id': fz.get('fuzzy_inquiry_id'),
                'version': fz.get('version', 1),
                'status': fz.get('status'),
            })
        amended_inq_ids = {am.get('inquiry_id') for am in amendment_results if am.get('inquiry_id')}
        for inq in state.get('inquiries', []):
            iid = inq.get('inquiry_id')
            if inq.get('created_message_id') == mid_str and iid not in amended_inq_ids:
                changes.append({
                    'event_type': 'open_inquiry',
                    'inquiry_id': iid,
                    'version': inq.get('version', 1),
                    'status': inq.get('status'),
                })
            elif inq.get('updated_message_id') == mid_str and inq.get('status') == 'cancelled' and iid not in amended_inq_ids:
                changes.append({
                    'event_type': 'cancel_inquiry',
                    'inquiry_id': iid,
                    'version': inq.get('version', 1),
                    'status': 'cancelled',
                })
        for am in amendment_results:
            changes.append({
                'event_type': 'amend',
                'amendment_id': am.get('amendment_id'),
                'target_type': am.get('target_type'),
                **({'deal_id': am['deal_id']} if am.get('deal_id') else {}),
                'inquiry_id': am.get('inquiry_id'),
                'quote_id': am.get('quote_id'),
                'version': am.get('version'),
                'operations': copy.deepcopy(am.get('operations', [])),
            })
        for dl in deal_results:
            changes.append({
                'event_type': 'withdraw_deal' if dl.get('status') == 'withdrawn' else 'deal',
                'deal_id': dl.get('deal_id'),
                'inquiry_id': dl.get('inquiry_id'),
                'status': dl.get('status'),
            })
        dl_ids = {str(dl.get('deal_id')) for dl in deal_results if dl.get('deal_id')}
        for wdl in (withdrawn_results or []):
            if str(wdl.get('deal_id')) in dl_ids:
                continue
            changes.append({
                'event_type': 'withdraw_ticket',
                'withdrawn_id': wdl.get('withdrawn_id') or wdl.get('deal_id'),
                'inquiry_id': wdl.get('inquiry_id'),
                'status': 'withdrawn',
            })
        for sdl in (deal_supplements or []):
            changes.append({
                'event_type': 'deal_supplement',
                'deal_id': sdl.get('deal_id'),
                'inquiry_id': sdl.get('inquiry_id'),
                'status': sdl.get('status'),
            })
    if intents:
        primary_intent = intents[0]
    elif processing_status == 'needs_clarification':
        primary_intent = 'NEEDS_CLARIFICATION'
    else:
        primary_intent = 'CHAT'
    quote_scope = None
    if 'BOND_NAME_COMPLETED' in intents:
        quote_scope = 'identity'
    elif quote_results and {'NEW_QUOTE', 'COUNTER_QUOTE'}.intersection(intents):
        if len(quote_results) > 1:
            quote_scope = 'batch'
        elif quote_results[0].get('directed'):
            quote_scope = 'directed'
        elif is_market_quote_intent(intents, target_inquiry_ids, deal_results):
            quote_scope = 'single'
    quote_label = {'single': '单券报价', 'batch': '批量报价', 'directed': '定向报价'}.get(quote_scope)
    intents_cn = [
        quote_label if (quote_label and it in ('NEW_QUOTE', 'COUNTER_QUOTE'))
        else SPOT_INTENT_LABELS_CN.get(it, it) for it in intents
    ]
    if intents_cn:
        primary_intent_cn = intents_cn[0]
    elif processing_status == 'needs_clarification':
        primary_intent_cn = '待澄清'
    else:
        primary_intent_cn = '日常沟通'
    raw_for_fast = str(message.get('raw_text') or '').strip()
    all_withdrawn: list[dict] = list(withdrawn_results or [])
    _seen_w = {str(w.get('deal_id')) for w in all_withdrawn}
    for dl in deal_results:
        if dl.get('status') == 'withdrawn' and str(dl.get('deal_id')) not in _seen_w:
            all_withdrawn.append(copy.deepcopy(dl))
            _seen_w.add(str(dl.get('deal_id')))
    is_trivial_chat = (
        bool(intents)
        and set(intents) <= {'CHAT', 'ACK'}
        and not re.search(r'\d|bid|ofr|出|收|拿|给|卖|买|二永|存单|永续|二级|国开|农发|口行|放|户', raw_for_fast, re.I)
    )
    # 归约层禁止模型建立或修改成交。已确认的纯应答也没有可以额外写入的要素。
    # 在决定是否请求模型时复用同一条件，避免调用后才丢弃结果。
    confirmed_only = (
        'MATCH_CONFIRM' in intents
        and not issues and not re.search(r'\d|行权|到期|发|放|户|清算|交割', raw_for_fast)
    ) or (
        formal_ticket_in_message and set(intents) == {'ACK'} and not issues
        and not (target_inquiry_ids or quote_results or amendment_results)
        and bool((state.get('sources', {}).get(mid_str) or {}).get('receipt_ids'))
    )
    # 模型只能补缺失字段。对手发言不能改本方量、户名和清算，且只有明确复述本方价才可补它。
    # 唯一目标的券码和对手价量均已齐备、也无行权或复述信息时，不再请求一个必被丢弃的补充。
    complete_counter = complete_sender = False
    if (message.get('message_direction') == 'received' and len(target_inquiry_ids) == 1
            and not issues and not re.search(r'你|您|行权|到期', raw_for_fast)):
        selected = _inquiry_by_id(state, target_inquiry_ids[0])
        terms = (selected or {}).get('fields') or {}
        complete_counter = bool(terms.get('bond_code') and terms.get('counter_yield_pct') is not None
                                and terms.get('counter_volume_wan') is not None)
    if message.get('message_direction') == 'sent' and len(target_inquiry_ids) == 1 and not issues:
        selected = _inquiry_by_id(state, target_inquiry_ids[0])
        terms = (selected or {}).get('fields') or {}
        # 发言方可补的方向、收益率和量已齐，不能再用可选的模型输出改写这些证据。
        # 已定位单券且唯一数字已还原为本方收益率时，没有第二个独立数量依据。
        price_only = (terms.get('price_notation') == 'YIELD_SHORTHAND'
                      and terms.get('bond_code') and terms.get('bond_name')
                      and terms.get('our_direction_source') != 'default_bid'
                      and selected.get('updated_message_id') == mid_str
                      and not re.search(r'[\n万亿千百手张元份]|(?i:kw|[kwe])(?![a-z])', raw_for_fast)
                      and re.findall(r'\d+(?:\.\d+)?', raw_for_fast) == [terms.get('raw_price_token')])
        complete_sender = (terms.get('our_direction') in ('bid', 'ofr') and terms.get('yield_pct') is not None
                           and (terms.get('volume_wan') is not None or price_only))
        # 本方只报量并点明要询的另一侧价格。唯一价格已有归属，不开放本方收益率给模型。
        if (not complete_sender and terms.get('volume_wan') and terms.get('counter_yield_pct') is not None
                and selected.get('updated_message_id')==mid_str and '\n' not in raw_for_fast
                and set(intents) <= {'MODIFY','NEW_INQUIRY'}):
            pattern = _ASK_OFR_PRICE if terms.get('our_direction')=='bid' else _ASK_BID_PRICE
            asked = pattern.search(raw_for_fast)
            if asked and _num_close(asked[1],terms['counter_yield_pct']):
                volume_terms, rejected = amount_expression_spans(raw_for_fast,domain='spot')
                complete_sender = (not rejected and len(volume_terms)==1
                                   and _num_close(volume_terms[0][2],terms['volume_wan']))
        if not complete_sender and not quote_results and set(intents) <= {'MODIFY', 'NEW_INQUIRY'}:
            complete_sender = _complete_cash_quantity(terms, raw_for_fast)
    patch_allowed = not (gated_only or bond_mentions or 'BOND_NAME_COMPLETED' in intents or 'CANCEL' in intents or 'DEAL_REPORT' in intents or deal_results or confirmed_only or complete_counter or complete_sender
                         or {'MARKET_TRADE_REFERENCE', 'UNASSIGNED_ACCOUNT', 'DEAL_AMEND_CONFLICT',
                             'COLLECTIVE_INSTRUCTION', 'QUANTITY_REPLACEMENT', 'SIZED_ACCEPTANCE'}.intersection(gate_reasons or ()))
    # 没有可写目标的普通文本不发起空仲裁。图像识别使用独立的工作流分支。
    no_open_target = not any(
        i.get('status') not in ('filled', 'cancelled', 'expired', 'withdrawn') and not i.get('deal_locked')
        for i in state.get('inquiries', ())
    )
    needs_llm = patch_allowed and not (
        intents in (['NEW_QUOTE'], ['DUPLICATE_IGNORED'], ['IGNORE_NON_SPOT'])
        or is_trivial_chat or (no_open_target and not issues and not quote_results)
    )
    analysis = {
        'primary_intent': primary_intent,
        'primary_intent_cn': primary_intent_cn,
        'intents': intents,
        'intents_cn': intents_cn,
        'target_inquiry_ids': target_inquiry_ids,
        'target_quote_ids': target_quote_ids,
        'target_fuzzy_inquiry_ids': target_fuzzy_inquiry_ids or [],
        'attribution_level': attr_level,
        'attribution_reason': attr_reason,
        'shorthand_recognitions': shorthands,
        'quote_count_in_message': 0 if quote_scope == 'identity' else len(quote_results),
        'amendment_count_in_message': len(amendment_results),
        'deal_count_in_message': len([d for d in deal_results if d.get('status') != 'withdrawn']),
        'withdrawn_count_in_message': len(all_withdrawn),
        'needs_llm_fallback': needs_llm,
        'llm_patch_allowed': patch_allowed,
        'gate_reasons': list(gate_reasons or []),
        'notices': list(notices or []),
    }
    if intents != ['DUPLICATE_IGNORED']:
        question = state.get('pending_deal_product_question')
        if question and question.get('source_message_id') == mid_str:
            analysis['deal_product_question'] = dict(question)
        revisions = [_deal_revision(am) for am in amendment_results if am.get('target_type') == 'deal']
        confirmed = (state.get('sources', {}).get(mid_str) or {}).pop('confirmed_deals', {})
        for did, evidence in confirmed.items():
            revision = (_deal_by_id(state, did) or {}).get('last_revision')
            if revision and revision['source_message_id'] != mid_str:
                revisions.append({**copy.deepcopy(revision), 'status': 'confirmed',
                                  'confirmation_message_id': mid_str, 'confirmation_turn': state.get('turn_seq'),
                                  'confirmation_evidence': evidence})
        if revisions:
            analysis['deal_revisions'] = revisions
        receipt_ids = (state.get('sources', {}).get(mid_str) or {}).pop('receipt_ids', {})
        if receipt_ids:
            changed = {d.get('deal_id') for d in deal_results} | set(confirmed)
            originals = {d['deal_id']: d for d in _live_deals(state) if d.get('deal_id') in receipt_ids}
            receipts = [_receipt_snapshot(originals[did], mid_str, leg)
                        for did, leg in receipt_ids.items() if did in originals and did not in changed]
            if receipts:
                analysis['receipt_confirmations'] = receipts
                analysis['receipt_confirmation_count_in_message'] = len(receipts)
                if not (quote_results or deal_results or amendment_results or target_inquiry_ids or issues):
                    # 到件是当轮的成交意图。它不占用成交序号、业务版本、核销量和对外事件。
                    analysis.update(primary_intent_cn='成交',intents_cn=['成交'],
                                    source_intent='RECEIPT_CONFIRMED',observation_only=True,
                                    counts_as_deal=False,target_deal_ids=[x['deal_id'] for x in receipts])
    terms_reference = (state.get('sources',{}).get(mid_str) or {}).get('deal_terms_reference')
    if terms_reference and not (deal_results or amendment_results or quote_results):
        analysis.update(primary_intent_cn='成交',intents_cn=['成交'],source_intent='DEAL_TERMS',
                        observation_only=True,counts_as_deal=False,target_deal_ids=[terms_reference])
    if quote_scope:
        analysis['quote_scope'] = quote_scope
    if (quote_scope == 'single' and not issues and message.get('message_direction') == 'received'
            and message.get('conversation_type') != 'group' and state['turn_seq'] == 1
            and not reference_info and not message.get('target_quote_id') and '\n' not in raw_for_fast):
        quote = quote_results[0]
        fields = quote['fields']
        if (fields.get('side_source') == 'default' and fields.get('quote_side') == 'ofr'
                and fields.get('ofr_volume_wan') and fields.get('ofr_yield_pct') is not None
                and not is_formatted_market_quote(dict(fields, evidence_text=raw_for_fast), [fields], raw_for_fast)):
            # 仅业务展示提示，不写询价、盘口中的本方条件或 Quebee 方向。
            analysis['our_direction_source'] = 'default_bid'
    if quote_scope == 'identity':
        f = (quote_results or message_items)[0]['fields']
        start = norm_spot_text(raw_for_fast).find(f['bond_name'])
        analysis['bond_name_evidence'] = {
            **bond_name_parts(f['bond_name']), 'bond_code': f.get('bond_code'), 'market': f.get('market'),
            'span': [start, start + len(f['bond_name'])] if start >= 0 else None,
        }
    # 本轮明示要素供业务视图只读展示，避免宿主根据原文二次拆单，或将上轮报价要素套入口头确认。
    if quote_results or deal_results or target_inquiry_ids:
        analysis['formal_ticket_in_message'] = formal_ticket_in_message
        analysis['stated_exercise_flag'] = _current_text_exercise_flag(raw_for_fast)
        analysis['stated_settlement_raw'] = _current_text_settlement_raw(raw_for_fast)
        for quote in quote_results:
            quote['stated_exercise_flag'] = _current_text_exercise_flag(quote.get('evidence_text') or raw_for_fast)
    if bond_mentions:
        analysis['bond_mentions'] = bond_mentions
    if reference_info:
        analysis['reference'] = reference_info
    for notice in notices or ():
        if notice.get('code') == 'UNASSIGNED_ACCOUNT':
            analysis['pending_account'] = notice['our_account_raw']
            analysis['pending_account_scope'] = notice['scope']
        elif notice.get('code') == 'STATED_DEAL_PRICE':
            analysis['reported_deal'] = notice['terms']
            analysis['primary_intent_cn'] = '成交'
        elif notice.get('code') == 'TRADE_PRICE_OFFER':
            analysis['primary_intent_cn'] = '询价'
            if message.get('message_direction') == 'received' and len(quote_results) == 1 and not target_inquiry_ids:
                analysis['sale_quote_id'] = quote_results[0].get('quote_id')
    return {
        'schema_version': 'spot-bond-context-1.0',
        'message_id': str(message['message_id']),
        'conversation_id': str(message['conversation_id']),
        'version': state['version'],
        'processing_status': processing_status,
        'message_intents': intents,
        'message_analysis': analysis,
        'message_items': message_items,
        'quote_results': quote_results,
        'fuzzy_inquiry_results': fuzzy_results or [],
        'current_results': current_results,
        'final_results': final_results,
        'amendment_results': amendment_results,
        'deal_results': deal_results,
        'withdrawn_results': all_withdrawn,
        'deal_supplements': list(deal_supplements or []),
        'business_records': business_records,
        'changes': changes,
        'issues': issues,
        'state': state,
    }
