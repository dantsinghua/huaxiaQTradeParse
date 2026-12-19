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
   - 成交明细记录 ID：`sd-XXXX`（`deal_results`），支持单笔/多笔分批成交自动核销询价量（`partial_filled` -> `filled`）。
"""
from __future__ import annotations

import copy
from datetime import datetime
from decimal import Decimal
import hashlib
import json
import re

if 'pack_workflow_object' not in globals():
    from huaxia.workflow_wire import pack_workflow_object, restore_workflow_object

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
    'EXPLICIT_INTEGER_YIELD_RE',
    'SETTLEMENT_DATE_TOKEN_RE',
    'SETTLEMENT_TOKEN_RE',
    'TENOR_TOKEN_RE',
    '_mask_quote_metadata',
    '_parse_single_quote_segment',
    '_put_market_prices',
    '_PRICE_RISK_TEXT',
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
)
if not all(_n in globals() for _n in _SPOT_PARSER_SYMBOLS):
    try:
        from huaxia.spot_bond_parser import (
            BOND_CODE_FULL_RE,
            BOND_NAME_NO_YEAR_PAT,
            BOND_NAME_QUOTE_RE,
            EXPLICIT_INTEGER_YIELD_RE,
            SETTLEMENT_DATE_TOKEN_RE,
            SETTLEMENT_TOKEN_RE,
            TENOR_TOKEN_RE,
            _mask_quote_metadata,
            _parse_single_quote_segment,
            _put_market_prices,
            _PRICE_RISK_TEXT,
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

CONDITIONAL_RE = re.compile(
    r'如果|要是|实在不行|万一|'
    r'(?:看着不对|不对|不行|不成|不可以|不够|不出|不卖|收不到|拿不到|谈不到)'
    r'(?:的话)?\s*[,，]?[\u4e00-\u9fff \t\d.%]{0,12}?就'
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
    r'要了|收了|要|拿|拿了|拿吧|拿下|点|点吧|点了吧|点点|点一下|那我点|好的?[,，\s]*点吧?|tkn[了呀吧~～]*|taken)$',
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
    r'^(?:可以|好|好的|好滴|好嘞|好呀|好吧|行|行的|行吧|没问题|ok+|okk+|也行)$',
    re.I,
)
ORAL_DONE_RE = re.compile(
    r'^(?:好的?[,，\s]*)?(?:'
    r'(?:done|成交|成了)(?:\s*(?:all|ttl))?|(?:all|ttl)\s+done'
    r'|(\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|\d{3,6})\s*(?:先\s*)?(?:done|成交)'
    r'|(?:done|成交)\s*(\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|\d{3,6})'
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
    r'|(?<![0-9A-Za-z])成交\s*[:：]?\s*\d+\.\d+\s*%?(?!\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万))'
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
_REF_SIZE = r'(?:\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|\d{3,6}(?![\d.]))'
_REF_PRICE = r'(?:收益率|价格?|位置|水平|附近|在|于|到)?\s*[:：]?\s*(\d+\.\d+)(?![\d.]|\s*(?:kw|k|e|w|万|亿))%?'
_REF_AMOUNT = rf'(?:(?:成交量|数量|金额|量)\s*[:：]?\s*)?{_REF_SIZE}'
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

# 单句询价中的债券简称（全新、尚未进入 bond_anchors 的券）
NEW_BOND_NAME_RE = re.compile(
    r'(?:(?<![0-9A-Za-z.])2[0-6](?![0-9])[\u4e00-\u9fffA-Za-z]{2,14}?'
    r'(?:(?:MTN|PPN|SCP|CP|CD|GN|TLAC非资本债|二级资本债|二级|永续债|永续|债)\d{0,4}[A-Z]{0,2}|[KYDFCGV]\d{1,3}|\d{2}[A-Z]?)'
    r'(?:\([^()\s]{1,8}\))?'
    r'|(?<![0-9A-Za-z.])2[0-6][\u4e00-\u9fff]{2,6}(?=\s*[（(]\s*\d{6,9}(?:\.(?:SH|SZ|IB|BJ))?\s*[)）]|\s*[（(]?\s*$|\s+\d)'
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
    'NEW_INQUIRY': '新建询价',
    'FUZZY_INQUIRY': '模糊询价',
    'NEW_QUOTE': '新增报价',
    'COUNTER_QUOTE': '对手对峙报价',
    'MODIFY': '修改报价',
    'SUPPLEMENT': '补充账户/交割要素',
    'MATCH_CONFIRM': '意向拍板确认',
    'DEAL_REPORT': '正式成交回执',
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
        if end < len(line) and line[end] in '，,':
            # 假设前件后的第一句承接动作仍受条件约束。独立的另一条明确报价照常解析。
            consequence = re.split(r'[，,。；;！!~～]', line[end + 1:], maxsplit=1)[0]
            if (re.match(r'\s*(?:那\s*)?(?:我们?|你们?|咱们?|您)?\s*(?:也|再|直接|还是)?就', consequence)
                    or (condition[0] in ('如果', '要是', '万一') and
                        re.search(r'点|要|拿|给我|给你|成交|done|tkn|gvn|撤|改', consequence, re.I))):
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
    'seller_raw',
    'buyer_raw',
    'exercise_flag',
    'exercise_type',
    'is_exercise',
})
_DEAL_CP_RE = re.compile(
    r'(?:交易对手|对手(?:方|机构)?|出给)\s*[:：]?\s*([A-Za-z0-9\u4e00-\u9fff（）()]{2,24})'
)
# 开新询价：量属于新询价，不回写已有成交。继续出/继续要即使价格相同也算新序列。
_NEW_INQUIRY_VOLUME_RE = re.compile(
    r'继续(?:出|要)|再(?:给|出|来|要|拿)|还有\s*\d|续量|另开|(?:来|拿)\s*\d'
)
# 改原成交的量：必须是改量用语。裸价格补丁、继续出/继续要不走这里。
_AMEND_DEAL_VOLUME_RE = re.compile(
    r'改量|量\s*改(?:为|成|到)|成交量\s*(?:改)?(?:为|成|到|是|:|：)?|(?:改为|改成|改到)\s*\d'
)
# 先把「要改成交」说出来。没有这句话，也没有引用上一笔成交时，后面的量价都不是改成交。
_DEAL_AMEND_ARM_RE = re.compile(
    r'改成交|要改成交|修改成交|机构改一下|改一下机构|成交改一下|改一下成交'
)
_CP_RENAME_RE = re.compile(
    r'^(?:把)?(?:交易对手|对手方|对手|机构)\s*(?:改|更正|更改|换)(?:为|成|到)?\s*(\S+)$'
    r'|^(?:改(?!为|成|到|量|成交|一下|清算|交割|行权|到期|价|收益率|户|账户|方向|券|期限|日期|时间)|(?:更正|更改)(?:交易对手|对手方|对手|机构)(?:为|成|到)?\s*)(\S+)$'
)
# 明确改清算（「清算改为明天+0」「清算更正为12.20+0」「改清算明天+0」）：只改清算，不改对手
_SETTLE_AMEND_RE = re.compile(
    r'^(?:把)?(?:清算|交割)(?:速度|日期|时间)?\s*(?:改|更正|更改|换)(?:为|成|到)?\s*(\S+)$'
    r'|^(?:改|更正|更改)(?:清算|交割)(?:速度|日期|时间)?(?:为|成|到)?\s*(\S+)$'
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
    state.setdefault('_deal_born', {})[str(deal_id)] = copy.deepcopy(deal)


def _seal_prior_deals(state: dict, prior: dict[str, dict], *, allow_withdraw: bool) -> None:
    """硬规则：已有成交只有被授权的改成交能改白名单字段。债券、价格、方向一律还原。"""
    allowed = {str(x) for x in (state.pop('_deal_amend_allow', []) or [])}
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
    for deal_id, snap in snaps.items():
        current = by_id.get(deal_id)
        if current is None:
            deals.append(copy.deepcopy(snap))
            continue
        snap_fields = copy.deepcopy(snap.get('fields') or {})
        if deal_id in allowed:
            current_fields = current.setdefault('fields', {})
            for key, value in list(current_fields.items()):
                if key not in _DEAL_AMEND_KEYS:
                    current_fields[key] = copy.deepcopy(snap_fields.get(key))
            for key, value in snap_fields.items():
                if key not in _DEAL_AMEND_KEYS:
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
    for idx, item in enumerate(deal_results):
        current = by_id.get(str((item or {}).get('deal_id') or ''))
        if current is not None:
            deal_results[idx] = copy.deepcopy(current)


def _bond_identity_conflict(name_a: str | None, name_b: str | None) -> bool:
    """两个债券简称是否明确指向不同的券：都带年份且年份不同，或都带期次且期次不同。"""
    a = re.sub(r'\s+|\([^()]*\)', '', str(name_a or ''))
    b = re.sub(r'\s+|\([^()]*\)', '', str(name_b or ''))
    if not a or not b:
        return False
    ya, yb = re.match(r'^(\d{2})(?=\D)', a), re.match(r'^(\d{2})(?=\D)', b)
    if ya and yb and ya.group(1) != yb.group(1):
        return True
    sa = re.search(r'(?<=\D)(\d{1,3})[A-Z]{0,2}$', a)
    sb = re.search(r'(?<=\D)(\d{1,3})[A-Z]{0,2}$', b)
    if sa and sb and int(sa.group(1)) != int(sb.group(1)):
        return True
    return False


def _norm_compare_text(text: str | None) -> str:
    return re.sub(r'\s+', '', norm_spot_text(text or ''))


def _build_reference_context(state: dict, message: dict) -> dict:
    """归纳当前消息的引用：被引消息编号、可用的被引原文（快照优先）、被引消息已识别出的报价/询价/成交 ID。"""
    rr = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
    snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
    rctx = message.get('reply_context') if isinstance(message.get('reply_context'), dict) else None
    ref_mid = str(message.get('reply_to_message_id') or rr.get('message_id') or (snap or {}).get('message_id') or '').strip() or None
    snap_text = str((snap or {}).get('raw_text') or '')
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
    if not linked_ids and rctx:
        for key, id_keys in (('inquiries', ('inquiry_id',)), ('quotes', ('quote_id',)), ('deals', ('deal_id', 'inquiry_id'))):
            for item in rctx.get(key) or []:
                if isinstance(item, dict):
                    for id_key in id_keys:
                        if item.get(id_key) and item[id_key] not in linked_ids:
                            linked_ids.append(item[id_key])
    # 会话压缩可能先移除旧消息索引，仍可用实体保留的来源编号恢复真实引用关系。
    if ref_mid and not linked_ids:
        for group, key in (('inquiries', 'inquiry_id'), ('quotes', 'quote_id')):
            for item in state.get(group) or []:
                if ref_mid in (item.get('source_message_ids') or []) or ref_mid in (
                    item.get('created_message_id'), item.get('source_message_id'), item.get('updated_message_id')
                ):
                    linked_ids.append(item[key])
    return {
        'ref_message_id': ref_mid,
        'has_reference': bool(ref_mid or text.strip()),
        'text': text,
        'text_source': source,
        'linked_ids': linked_ids,
        'diverged': diverged,
        'context': rctx,
    }


def _lot_reference_ids(message: dict, reference: dict | None) -> set[str]:
    """明确指定的报价编号优先于整条被引消息中的关联编号。"""
    explicit = message.get('target_quote_id')
    if explicit:
        return {str(explicit)}
    return {str(key) for key in (reference or {}).get('linked_ids') or [] if key}


def _lot_is_referenced(item: dict, refs: set[str]) -> bool:
    return bool(refs) and (
        any(item.get(k) in refs for k in ('inquiry_id', 'business_quote_id', 'quote_id', 'deal_id'))
        or bool(refs.intersection(item.get('related_quote_ids') or []))
    )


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
        {a for a in (anchor.get('aliases') or []) if isinstance(a, str) and len(a) >= 2}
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
    replayed = process_spot_message(synthetic, state)['state']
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
    for nm in NEW_BOND_NAME_RE.finditer(line):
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


def _enrich_inquiry_bid_ofr_highlight(inq: dict) -> dict:
    """标准化询价单的双边盘口展示槽位与我方询价方向目标高亮标识。
    例如：我要收券（our_direction='bid'），我实际 bid 2.55，询对手 ofr 2.60 ->
         bid_yield_pct=2.55, ofr_yield_pct=2.60, highlighted_target_side='ofr', highlighted_target_yield_pct=2.60。
    方向未明确（our_direction=None）时保留 None，不静默写成 'bid'。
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
    mt = str(message.get('message_time') or '').strip()
    m = re.match(r'^(\d{4}[-/]\d{1,2}[-/]\d{1,2})', mt)
    if m:
        parts = re.split(r'[-/]', m.group(1))
        return f'{int(parts[0]):04d}-{int(parts[1]):02d}-{int(parts[2]):02d}'
    return '1970-01-01'


def _message_epoch_hours(message_time: str | None) -> float | None:
    if not message_time:
        return None
    s = str(message_time).strip().replace('Z', '+00:00')
    try:
        dt = datetime.fromisoformat(s)
        return dt.timestamp() / 3600.0
    except ValueError:
        return None


def _is_focus_closed(state: dict, inq: dict | None) -> bool:
    if not inq:
        return True
    return bool(
        inq.get('status') in ('filled', 'cancelled', 'expired')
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
    """在跨多日连续会话（如 a1-b1 全流程连续上下文）中，超过 18 小时未成交的隔日旧询价自动归档为 expired，保留 bond_anchors 历史记忆。"""
    now_h = _message_epoch_hours(current_message.get('message_time'))
    if now_h is None:
        return
    for inq in state.get('inquiries', []):
        if inq.get('status') in ('cancelled', 'filled', 'expired'):
            continue
        last_h = inq.get('updated_epoch_hours')
        if isinstance(last_h, (int, float)) and (now_h - last_h) > max_idle_hours:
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
    for key, default in initial_spot_state(message).items():
        parsed.setdefault(key, default)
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


def _mentioned_order(source_id, row):
    """只有新的承接指令才能使用。保留来源标识，不分配行情编号或写入对手盘口。"""
    return {'mention_source': source_id, 'fields': row, 'market_volume_only_side': row.get('_single_tail_side')}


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
        for al in a.get('aliases', []):
            alias_entries.append((len(al), a.get('turn_seq', 0), al, a))
    alias_entries.sort(key=lambda x: (-x[0], -x[1]))

    occupied = [False] * len(text)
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
    nm = NEW_BOND_NAME_RE.search(work_s)
    bond_name = None
    if nm:
        cand = nm.group(0)
        if (
            not re.fullmatch(r'[0-9a-f]{6,}', cand, re.I)
            and not re.fullmatch(r'\d+(?:Y|D|M|BP|kw|k|w|e|万|亿)', cand, re.I)
            and not any(w in cand for w in NEW_BOND_NAME_STOPWORDS)
        ):
            bond_name = cand
            spans.append(nm.span())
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
    if not s:
        return False
    prof = _as_profile(profile)
    for pat in prof.get('own_bot_name_patterns') or ():
        if pat and re.search(r'(?:^|\s+)来自\s*' + re.escape(pat) + r'.*$', s):
            return True
    if prof.get('enable_test_mask_aliases') and re.search(r'(?:^|\s+)来自\s*中国理财机器人.*$', s):
        return True
    return False


def _strip_own_bot_marker(line: str, profile: dict | None = None) -> str:
    s = str(line or '')
    prof = _as_profile(profile)
    pats = [p for p in (prof.get('own_bot_name_patterns') or ()) if p]
    if prof.get('enable_test_mask_aliases') and '中国理财机器人' not in pats:
        pats.append('中国理财机器人')
    for pat in pats:
        ep = re.escape(pat)
        s = re.sub(r'^(?:来自\s*)?' + ep + r'[\s:：,，]*', '', s)
        s = re.sub(r'\s+来自\s*' + ep + r'.*$', '', s)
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
        r'(?:有|还(?:能|可以)?|你|你们|您)?\s*(?:出|卖)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)'
        r'|有(?:什么)?\s*(?:ofr|offer)\s*(?:吗|嘛|么)?',
        s,
        re.I,
    ):
        return 'bid', 'bid'
    # 我方询问对方是否收/买/有bid："2.26收吗?"、"2.26买吗?"、"有bid吗?"、"你收2000吗?" -> 我方想卖 (our_direction='ofr')
    if is_sent and re.search(
        r'(?:有|还(?:能|可以)?|你|你们|您)?\s*(?:收(?!到|益|盘)|买)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)'
        r'|有(?:什么)?\s*bid\s*(?:吗|嘛|么)',
        s,
        re.I,
    ):
        return 'ofr', 'ofr'
    # 对方询问我方是否收/买："还能多收吗"、"还收吗"、"还要吗"、"2.26收吗" -> 我方为 bid
    if not is_sent and re.search(
        r'还能多收(?:吗|嘛|么)|还收(?:吗|嘛|么)|还要(?:吗|嘛|么)'
        r'|(?:你|你们|您)?\s*(?:收(?!到|益|盘)|买)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)',
        s,
    ):
        return 'bid', 'ofr'
    # 对方询问我方是否出/卖/有ofr："2.26出吗?"、"还能出吗?"、"有ofr吗?"、"你卖吗?" -> 对方想买，我方为 ofr
    if not is_sent and re.search(
        r'(?:还(?:能|可以)?|有|你|你们|您)?\s*(?:出|卖)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)'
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
            r'(?<![A-Za-z])(?:bid|tkn|taken)(?![A-Za-z])|(?<![充查回拒代应])收(?!到|益|盘)|买入|押\s*\d|(?:点一下|点点|点了吧|点吧|点了|点~|\d\s*点|(?<![不别没未])(?:可以|能|我|就|直接)\s*点)|来\s*\d|给我|给偶|(?<!不)(?:要\s*\d|要了|也可以要|这个要|我要(?!出|卖))',
            s,
            re.I,
        )
    )
    has_ofr_kw = bool(
        re.search(
            r'(?<![A-Za-z])(?:ofr|offer|gvn|given)(?![A-Za-z])|我也出|挂卖|(?<![退发不没未别卖能])出(?:\s*\d|给|吧|了|$)|(?<![不没])能出|卖出|(?<![不别没未买挂])卖(?!光|完|空|掉|不了|不出|不掉|不动|方)|给你|(?<!出)给(?=[1-9]\d{2,}|\s*[1-9]\d*\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万))',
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
        'volume_wan',
        'settlement_raw',
        'clearing_time',
        'counterparty_name',
        'seller_raw',
        'buyer_raw',
        'exercise_flag',
        'exercise_type',
        'is_exercise',
    )
    if target_type == 'quote':
        tracked_keys = quote_keys
    elif target_type == 'deal':
        tracked_keys = deal_keys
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
    amendment_list.append(amendment)


def _live_deals(state: dict) -> list[dict]:
    return [d for d in (state.get('deals') or []) if d.get('status') not in ('withdrawn', 'cancelled')]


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
    if not mid or ref['diverged']:
        return []
    linked = (state.get('message_quote_links') or {}).get(mid, ())
    return [
        d for d in _live_deals(state)
        if d['deal_id'] in linked or d.get('source_message_id') == mid
        or any(c.get('message_id') == mid for c in _deal_chain(d))
    ]


def _reply_targets_deal(state: dict, message: dict) -> dict | None:
    deals = _reply_deals(state, message)
    return deals[0] if len(deals) == 1 else None


def _unique_amend_deal(state: dict, message: dict) -> dict | None:
    """改成交不能在多笔成交里猜。引用优先，其次是已经声明过的那笔，最后才是会话里唯一的一笔。"""
    if _build_reference_context(state, message)['has_reference'] or message.get('target_quote_id'):
        return _reply_targets_deal(state, message)
    pending = _deal_by_id(state, state.get('pending_deal_amend_id'))
    if pending is not None:
        return pending
    live = _live_deals(state)
    if len(live) == 1 and not any(not _is_focus_closed(state, i) for i in _active_inquiries(state)):
        return live[0]
    return None


def _ticket_identity_matches(fields: dict, ticket: dict) -> bool:
    side = ticket.get('our_direction')
    return (
        _deal_bond_same(fields, ticket)
        and (not side or side == fields.get('our_direction'))
        and _stated_price_matches_deal(fields, ticket.get('yield_pct'), ticket.get('net_price'), ticket.get('full_price'))
    )


def _ticket_amend_target(state: dict, message: dict, deal_dict: dict) -> tuple[dict | None, bool]:
    """标准化成交单默认是新成交。只有引用了上一笔、前面已经声明要改，或本条消息在成交单之外明确写了改口词（更正/改一下…），才改同一笔。"""
    raw = norm_spot_text(str(message.get('raw_text') or ''))
    ev = norm_spot_text(str(deal_dict.get('evidence_text') or ''))
    # 只看本行和紧邻的单独改口前缀。拼在下一行的问句、否定或另一张单据不影响当前成交。
    prior = raw.partition(ev)[0].rstrip().splitlines() if ev and ev in raw else []
    # 改口前缀行先去中介装饰（「【国利】更正：」「信唐 1) 更正：」），中介名不能改变是否改同一笔的结论。
    prior_line = strip_broker_decor(prior[-1]) if prior else ''
    rest = prior_line if prior and re.fullmatch(r'[\s，,:：]*(?:刚才那笔|这笔|上一笔)?(?:更正|改一下|改成交|修改成交)[\s，,:：]*', prior_line) else ''
    # 成交单证据可能连带了行首的改口词或中介标签（「【国利】更正：…」「信唐 1) 更正：…」「更正：【平安】1) …」），先剥离中介装饰再截到腿号/券码之前
    ev_clean = strip_broker_decor(ev) if ev else ''
    ev_head = re.split(r'【|(?<!\d)\d\s*[)）]|\d{6,9}', ev_clean, maxsplit=1)[0] if ev_clean else ''
    prefix = rest + ' ' + ev_head
    correction = bool(_TICKET_CORRECTION_RE.search(prefix))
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
        candidates = [d for d in _live_deals(state) if d['deal_id'] == state['pending_deal_amend_id']]
    elif correction:
        candidates = [d for d in _live_deals(state) if _deal_bond_same(d['fields'], deal_dict)][-1:]
    else:
        # 完成改口后紧接的同要素重发单只回执本次修改，绝不借它继续改另一组量价。
        echo = _deal_by_id(state, state.pop('amendment_receipt_id', None))
        if echo and _ticket_terms_match(state, echo, deal_dict, message):
            return echo, False
        return None, False
    compatible = [d for d in candidates if _ticket_identity_matches(d['fields'], deal_dict)]
    return (compatible[0], False) if len(compatible) == 1 else (None, True)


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
) -> bool:
    """「机构改一下」「改兴银理财」这类明确改口。不成交单，也不另开成交。"""
    text = (line or '').strip()
    if _AMEND_REFUSAL.search(text) or CONDITIONAL_RE.search(text):
        return False
    if _DEAL_AMEND_ARM_RE.search(text) and not _AMEND_DEAL_VOLUME_RE.search(text):
        target = _unique_amend_deal(state, message)
        if target is None:
            return False
        state['pending_deal_amend_id'] = target.get('deal_id')
        if 'DEAL_AMEND' not in intents:
            intents.append('DEAL_AMEND')
        attribution_records.append(('L2_REPLY_REFERENCE', f"声明修改成交 {target.get('deal_id')}，尚未改债券、价格和方向"))
        if seg_rec is not None:
            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            seg_rec.target_refs.append(target.get('deal_id'))
        return True
    renamed = _CP_RENAME_RE.match(text)
    if not renamed:
        settle_m = _SETTLE_AMEND_RE.match(text)
        if not settle_m:
            return False
        new_settle = (settle_m.group(1) or settle_m.group(2) or '').strip(' ：:，,。')
        if not new_settle or not re.search(r'\d|今|明|后', new_settle):
            return False
        target = _unique_amend_deal(state, message)
        if target is None:
            return False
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
            state['amendment_receipt_id'] = target['deal_id']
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
    if target is None:
        return False
    amended = _apply_deal_amendment(
        state,
        target,
        message,
        amendment_results,
        volume_wan=None,
        settlement_raw=None,
        exercise_flag=None,
        counterparty_name=name,
        attribution_level='L2_REPLY_REFERENCE',
    )
    if not amended:
        return False
    if deal_results is not None:
        deal_results.append(copy.deepcopy(target))
        state['amendment_receipt_id'] = target['deal_id']
    current_items.append(copy.deepcopy(target))
    if 'DEAL_AMEND' not in intents:
        intents.append('DEAL_AMEND')
    attribution_records.append(('L2_REPLY_REFERENCE', f"按明确改口修改成交 {target.get('deal_id')} 的交易对手"))
    if seg_rec is not None:
        seg_rec.speech_act = 'SUPPLEMENT_ONLY'
        seg_rec.target_refs.append(target.get('deal_id'))
        seg_rec.written_fields.append('counterparty_name')
    return True


def _apply_deal_amendment(
    state: dict,
    deal: dict,
    message: dict,
    amendment_results: list[dict],
    *,
    volume_wan: float | None,
    settlement_raw: str | None,
    exercise_flag: str | None,
    counterparty_name: str | None,
    attribution_level: str,
    seller_raw: str | None = None,
    buyer_raw: str | None = None,
) -> bool:
    """只在已经授权的改成交上动用。债券、价格、交易方向保持原值。"""
    state.pop('pending_deal_amend_id', None)
    if volume_wan is not None and not _volume_fits(state, deal, volume_wan):
        return False
    before = copy.deepcopy(deal.get('fields') or {})
    fields = deal.setdefault('fields', {})
    if volume_wan is not None:
        fields['volume_wan'] = volume_wan
    if settlement_raw:
        fields['settlement_raw'] = settlement_raw
        fields['clearing_time'] = settlement_raw
        enrich_delivery_date_fields(fields, message.get('message_time'))
    if exercise_flag:
        fields['exercise_flag'] = exercise_flag
        fields['exercise_type'] = exercise_flag
        fields['is_exercise'] = True if exercise_flag == '行权' else (False if exercise_flag == '到期' else None)
    if seller_raw:
        fields['seller_raw'] = seller_raw
    if buyer_raw:
        fields['buyer_raw'] = buyer_raw
    if counterparty_name:
        fields['counterparty_name'] = counterparty_name
        fields.pop('counterparty_from_session', None)
        if not seller_raw and not buyer_raw:
            our_dir = fields.get('our_direction')
            if our_dir == 'bid':
                fields['seller_raw'] = counterparty_name
            elif our_dir == 'ofr':
                fields['buyer_raw'] = counterparty_name
    for key, value in before.items():
        if key not in _DEAL_AMEND_KEYS:
            fields[key] = copy.deepcopy(value)
    changed = any(fields.get(key) != before.get(key) for key in _DEAL_AMEND_KEYS)
    if not changed:
        deal['fields'] = before
        return False
    deal['version'] = int(deal.get('version') or 1) + 1
    deal['updated_message_id'] = message.get('message_id')
    state.setdefault('_deal_amend_allow', []).append(deal.get('deal_id'))
    _link_message_entity(state, message['message_id'], deal['deal_id'])
    # 改量后同步询价已成交量：只在这笔成交曾计入询价已成交量（由中介成交单/汇总单确认）时按新量重算
    old_v, new_v = before.get('volume_wan'), fields.get('volume_wan')
    if old_v is not None and new_v is not None and not _num_close(old_v, new_v) and deal.get('inquiry_id'):
        stages = [c.get('stage') for c in (deal.get('confirmation_chain') or [])] or [deal.get('confirmation_stage')]
        inq = _inquiry_by_id(state, deal.get('inquiry_id'))
        if inq is not None and any(s in ('broker_ticket', 'summary_ticket') for s in stages):
            inf = inq['fields']
            previous = _credited_volume(deal, old_v)
            other = max(0.0, (inf.get('filled_volume_wan') or 0.0) - previous)
            credit = 0.0 if 'summary_ticket' in stages and other >= new_v else new_v
            deal['credited_volume_wan'] = credit
            filled = other + credit
            inf['filled_volume_wan'] = filled
            target_vol = inf.get('volume_wan') or float(new_v)
            rem = max(0.0, target_vol - filled)
            inf['remaining_volume_wan'] = rem
            if inq.get('status') in ('filled', 'partial_filled'):
                inq['status'] = 'filled' if rem <= 1e-6 else 'partial_filled'
            inq['version'] = int(inq.get('version') or 1) + 1
            inq['updated_message_id'] = message.get('message_id')
    _record_amendment(
        state,
        amendment_results,
        target_type='deal',
        entity=deal,
        before_fields=before,
        after_fields=fields,
        attribution_level=attribution_level,
        raw_tokens={},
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
    elif existing is not None and existing['fields'].get('our_direction') in ('bid', 'ofr'):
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
    if ef.get('our_direction') not in ('bid', 'ofr'):
        ef['our_direction'] = inferred_dir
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
) -> dict:
    """仅对手方的行情入簿。同券已有活跃询价时同步更新对手报价。"""
    mid = message['message_id']
    direction = message.get('message_direction') or 'received'
    if direction != 'received':
        raise ValueError('COUNTERPARTY_QUOTE_REQUIRED')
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
    candidates = [] if multi_lot else [q for q in previous if q['quote_id'] not in closed_qids]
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
        or prev_quote['fields'].get('bid_yield_pct') != clean_fields.get('bid_yield_pct')
        or prev_quote['fields'].get('ofr_yield_pct') != clean_fields.get('ofr_yield_pct')
        or prev_quote['fields'].get('bid_volume_wan') != clean_fields.get('bid_volume_wan')
        or prev_quote['fields'].get('ofr_volume_wan') != clean_fields.get('ofr_volume_wan')
        or prev_quote['fields'].get('net_price') != clean_fields.get('net_price')
        or prev_quote['fields'].get('full_price') != clean_fields.get('full_price')
        or prev_quote['fields'].get('bid_price_yuan') != clean_fields.get('bid_price_yuan')
        or prev_quote['fields'].get('ofr_price_yuan') != clean_fields.get('ofr_price_yuan')
    ):
        before_q = copy.deepcopy(prev_quote['fields'])
        prev_quote['version'] += 1
        prev_quote['updated_message_id'] = mid
        if mid not in prev_quote['source_message_ids']:
            prev_quote['source_message_ids'].append(mid)
        for key in ('bid_price_yuan', 'ofr_price_yuan', 'market_prices'):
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
        state['quotes'].append(q_entity)
        if 'NEW_QUOTE' not in intents:
            intents.append('NEW_QUOTE')

    # R4: 若是对手方发来盘口，按 CODE/NAME 双键匹配已有活跃询价单并只更新与我方方向相对的一侧（K3）；
    # 若无该券活跃询价单，只进行情簿（K2），若有活跃模糊询盘且品种匹配则归入候选报价池。
    matched_concrete_inq = False
    if direction == 'received':
        live = [
            i for i in reversed(_active_inquiries(state))
            if not _is_focus_closed(state, i) and _inquiry_matches_bond(
                i, clean_fields.get('bond_code'), clean_fields.get('bond_name'), clean_fields.get('market')
            )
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
                if our_dir not in ('bid', 'ofr'):
                    if q_side == 'ofr':
                        our_dir = 'bid'
                    elif q_side == 'bid':
                        our_dir = 'ofr'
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
                    inq['version'] += 1
                    if inq.get('status') == 'inquiring':
                        inq['status'] = 'negotiating'
                    inq['updated_message_id'] = mid
                    inq['updated_turn_seq'] = state.get('turn_seq', 0)
                    inq['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time')) or inq.get('updated_epoch_hours')
                    if mid not in inq['source_message_ids']:
                        inq['source_message_ids'].append(mid)
                    if target_inquiry_ids is not None and inq['inquiry_id'] not in target_inquiry_ids:
                        target_inquiry_ids.append(inq['inquiry_id'])
                    current_items.append(copy.deepcopy(inq))
                    _link_message_entity(state, mid, inq['inquiry_id'])
                    if 'COUNTER_QUOTE' not in intents:
                        intents.append('COUNTER_QUOTE')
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
) -> tuple[dict | None, dict | None, str, str]:
    """执行 L1~L5 上下文归属阶梯，返回 (target_inquiry, target_anchor, level, reason)。"""
    active_inqs = [inq for inq in _active_inquiries(state) if not _is_focus_closed(state, inq)]
    anchors = list(state.get('bond_anchors', {}).values())

    def _add_cand(inq_obj: dict | None) -> None:
        if cand_out is not None and inq_obj and inq_obj.get('inquiry_id') not in cand_out:
            cand_out.append(inq_obj['inquiry_id'])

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
    explicit_qid = message.get('target_quote_id')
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
                            'aliases': _build_bond_aliases(d_name, d_code),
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
                            'aliases': _build_bond_aliases(d_name, d_code),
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

    # R8: 无券名无价格的拍板/确认/条件句优先回到存在 has_pending_ask 的未结案询价（如 R9–R12 回到 24镇城03）
    if not raw_decimal_yields and not raw_digit_tokens:
        pending_ask_inqs = [i for i in active_inqs if i.get('has_pending_ask')]
        if len(pending_ask_inqs) == 1:
            pinq = pending_ask_inqs[0]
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
            if q['quote_id'] == focus_qid and q.get('status') != 'cancelled':
                anc_k = _field_anchor_key(state, q['fields'])
                anc = state['bond_anchors'].get(anc_k) if anc_k else None
                return (find_inq_for_anchor(anc) if anc else None), anc, 'L5_TEMPORAL_FOCUS', f'继承最近焦点报价 {focus_qid}'

    return None, None, 'UNRESOLVED', '缺少可归属的债券上下文'


def _invalid_acceptance_size(text: str, amount: float | None) -> bool:
    """在扣除券名、期限、清算等要素后校验确认量。错量不得退化为接受全量。"""
    if amount is not None and amount <= 0:
        return True
    if re.search(rf'(?:[-−－—–负~～]|{_REF_SIZE}\s*(?:至|到|或(?:者)?|/))\s*{_REF_SIZE}', text, re.I):
        return True
    return amount is None and bool(re.search(r'(?<![\d.])0(?:\d*|\.0+)(?![\d.])', text))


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
) -> dict:
    """K5 / R7 B5: 口头 done / 成交确认时独立生成成交单（新 deal_id != inquiry_id），成交价量取最后提案方，绝不回写覆盖询价单价量。"""
    mid = message['message_id']
    # 重复确认：同一询价已有有效成交，又来一个光秃秃的 done（或先改量再 done）时不新开成交编号。
    # 只有询价仍是部分成交且本句报了另一个量时，才视为剩余量的新成交。
    prior_deal = next(
        (
            d for d in reversed(state.get('deals') or [])
            if d.get('inquiry_id') == inq.get('inquiry_id') and d.get('status') not in ('withdrawn', 'cancelled')
        ),
        None,
    )
    if prior_deal is not None:
        prior_v = (prior_deal.get('fields') or {}).get('volume_wan')
        is_partial = inq.get('status') == 'partial_filled'
        if not (is_partial and explicit_volume_wan is not None and not _num_close(explicit_volume_wan, prior_v)):
            state['last_closed_inquiry_id'] = inq['inquiry_id']
            state['last_closed_turn_seq'] = state.get('turn_seq', 0)
            _set_focus(state, None)
            current_items.append(copy.deepcopy(prior_deal))
            _link_message_entity(state, mid, prior_deal['deal_id'])
            return prior_deal
    deal_id = _alloc_id(state, 'deal', 'bd')
    f = inq['fields']
    our_dir = f.get('our_direction') if f.get('our_direction') in ('bid', 'ofr') else None
    ex_flag = (
        '行权' if '行权' in (evidence_text or '')
        else ('到期' if re.search(r'到期(?:\s|$|[)）,，*])', evidence_text or '') else f.get('exercise_flag'))
    )
    tenor = f.get('tenor_raw') or (anc or {}).get('tenor_raw')
    clearing = f.get('settlement_raw')
    explicit_cp = None if f.get('counterparty_institution_from_session') else f.get('counterparty_institution_raw')
    cp_name = explicit_cp or f.get('counterparty_institution_raw') or message.get('counterparty_name')
    cp_from_session = bool(cp_name and not explicit_cp)
    canon_name = (extract_identity_profile(message, state).get('canonical_name') or '华夏理财')
    rel_qid = (inq.get('related_quote_ids') or [None])[-1]
    last_prop = inq.get('last_proposer')
    if last_prop == 'counter':
        deal_y = f.get('counter_yield_pct') if f.get('counter_yield_pct') is not None else f.get('yield_pct')
        deal_v = explicit_volume_wan if explicit_volume_wan is not None else (
            f.get('counter_volume_wan') if f.get('counter_volume_wan') is not None else f.get('volume_wan')
        )
        p_form_hint = f.get('counter_price_form') or f.get('our_price_form')
    else:
        deal_y = f.get('yield_pct') if f.get('yield_pct') is not None else f.get('counter_yield_pct')
        deal_v = explicit_volume_wan if explicit_volume_wan is not None else (
            f.get('volume_wan') if f.get('volume_wan') is not None else f.get('counter_volume_wan')
        )
        p_form_hint = f.get('our_price_form') or f.get('counter_price_form')
    p_form, _pv, p_disp = format_deal_price_display(
        deal_y,
        net_price=f.get('net_price'),
        full_price=f.get('full_price'),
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
        'net_price': f.get('net_price'),
        'full_price': f.get('full_price'),
        'price_form': p_form,
        'price_display': p_disp,
        'volume_wan': deal_v,
        'settlement_raw': clearing,
        'clearing_time': clearing,
        'seller_raw': (cp_name if our_dir == 'bid' else (canon_name if our_dir == 'ofr' else None)),
        'buyer_raw': (canon_name if our_dir == 'bid' else (cp_name if our_dir == 'ofr' else None)),
        'counterparty_name': cp_name,
        'counterparty_from_session': cp_from_session,
        'our_direction': our_dir,
        'our_direction_cn': ('买入(收券)' if our_dir == 'bid' else ('卖出(出券)' if our_dir == 'ofr' else None)),
    }
    enrich_delivery_date_fields(deal_fields, message.get('message_time'))
    deal_entity = {
        'deal_id': deal_id,
        'inquiry_id': inq['inquiry_id'],
        'quote_id': rel_qid,
        'status': 'matched',
        'source_message_id': mid,
        'confirmation_stage': 'oral_done',
        'confirmation_chain': [{'stage': 'oral_done', 'message_id': mid}],
        'fields': deal_fields,
        'evidence_text': evidence_text,
    }
    # 询价视图对齐确认后的条件，成交实体另留接受前的双方原提议，不能用成交量反推原报量。
    if proposal is not None:
        deal_entity['proposal_before_confirmation'] = {
            key: proposal.get(key) for key in (
                'our_direction', 'our_price_form', 'yield_pct', 'net_price', 'full_price', 'volume_wan',
                'counter_price_form', 'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan',
            ) if proposal.get(key) is not None
        }
    inq['deal_locked'] = True
    if inq.get('status') not in ('filled', 'partial_filled'):
        inq['status'] = 'matched'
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
PURE_ACK_RE = re.compile(
    r'^(?:(?:好(?:的|滴|嘞|哒|呀|吧|啊|哦)?|ok(?:的|啦|咯)?|嗯|行(?:的|吧)?|可以(?:的)?|收到|没问题|也行|1)[\s,，、.。!！~～]*)+$',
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
    folded = re.sub(r'1{2,6}', '1', folded)
    folded = re.sub(r'(?i)ok+', 'ok', folded)
    return bool(PURE_ACK_RE.fullmatch(folded))


# 单要素应答（docs/应答语语义口径.md 第 2 节第 1 条）：「要素名 + 应答词」（价格OK、价可以、量没问题、这个价可以…）
# 只认可了一个要素，一律不算确认成交、不拍板，不论此前是否已有别的要素谈妥；不改状态、价量。模型判成确认的，规则层否决。
PARTIAL_ELEMENT_ACK_RE = re.compile(
    r'^(?:这个|这|那个|那|你的|你这个|你这|你那个|你那|我这边|我这)?'
    r'(?:价格|价位|价钱|价|收益率|利率|点位|数量|量|金额|规模|期限|清算速度|清算|交割)'
    r'(?:上|方面|这块|这边|的话)?(?:也|都|是|就|我|我们|这边)*'
    r'(?:ok(?:k+|的|啦)?|可以(?:的|啊|呀)?|行(?:的|吧)?|没问题|没毛病|合适|也行|好的?|对的?|同意|认可|能接受|接受|满足|ok没问题)'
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
    """最近上文：本句之前最近一条有内容的消息（任一方）。跳过空消息、纯装饰（表情/图片/标点）和纯应答语（应答语本身无含义）。"""
    for s_mid, src in reversed(list((state.get('sources') or {}).items())):
        if str(s_mid) == str(current_mid):
            continue
        raw = str((src or {}).get('raw_text') or '')
        if not raw.strip() or _is_decor_only(raw) or _is_pure_ack(raw) or src.get('reference_price_only'):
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
    if src.get('bond_info_only'):
        return 'OTHER', '上文只提供债券身份', None
    raw = norm_spot_text(str(src.get('raw_text') or ''))
    if raw.lstrip().startswith('[withdraw msg]'):
        return 'OTHER', '上文是撤回消息', None
    if str(src.get('message_id')) in set(state.get('direction_conflict_message_ids') or []):
        return 'OTHER', '上文成交用语与已定方向矛盾（未拍板）', None
    core = _ack_core(raw)
    linked = list((state.get('message_quote_links') or {}).get(str(src.get('message_id')), []) or [])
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
    if (_AT_TRADE_OFFER.search(core) and ctx_inq_id
            and _proposal_answers_open_offer(state, src, ctx_inq_id)):
        return 'DEAL_INTENT', '以成交价明确报卖的议价提议', ctx_inq_id
    if MARKET_TRADE_REF_RE.search(core) and not re.search(r'点|要|拿|给你|给我|tkn|gvn', core, re.I):
        return 'OTHER', f"上文是市场成交参考：{core[:30]}", None
    if ACK_CTX_DEAL_INTENT_RE.search(core):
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


def _source_bond_keys(state: dict, mid: str, src: dict) -> set[str]:
    """一条历史消息涉及的券：它关联的询价/行情，加上原文里点名的券。"""
    keys: set[str] = set()
    linked = set(str(x) for x in ((state.get('message_quote_links') or {}).get(str(mid), []) or []))
    if linked:
        for ent in [*(state.get('inquiries') or []), *(state.get('quotes') or [])]:
            if str(ent.get('inquiry_id') or ent.get('quote_id')) in linked:
                f = ent.get('fields') or {}
                keys |= _bond_identity_keys(f.get('bond_code'), f.get('bond_name'))
    raw = _ack_core(str((src or {}).get('raw_text') or ''))
    ancs, _ = _match_explicit_bonds_in_text(state, raw)
    for a in ancs:
        keys |= _bond_identity_keys(a.get('bond_code'), a.get('bond_name'))
    code, _mkt, name, _sp = _extract_new_bond_from_line(raw)
    keys |= _bond_identity_keys(code, name)
    return keys


def _resolve_ack_context_with_source(state: dict, current_mid: str) -> tuple[str, str, str | None, dict | None]:
    """按最近上文裁定应答语含义，同时返回命中的上文 source 记录以便检查发言方方向。"""
    designated: set[str] | None = None
    designated_scan = 0
    for s_mid, src in reversed(list((state.get('sources') or {}).items())):
        if str(s_mid) == str(current_mid):
            continue
        raw = str((src or {}).get('raw_text') or '')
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
        v_val = parse_single_volume(v_tok) if v_tok else None
        return 'PURE_CONFIRM', 'B5', v_val
    if not is_sent:
        m_bh = BROKER_HIT_RE.fullmatch(core)
        if m_bh:
            return 'PURE_CONFIRM', 'BROKER_HIT', parse_single_volume(m_bh.group(1))
    if is_sent and OUR_TAKE_BID_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B1', None
    if is_sent and OUR_HIT_OFR_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B2', None
    if not is_sent and COUNTER_TKN_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B3_TKN', None
    if not is_sent and COUNTER_GVN_CONFIRM_RE.fullmatch(core):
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
) -> bool:
    """S7：把成交后的账户分配句写到对应成交与询价的 our_account_raw / account_allocations。处理了就返回 True。"""
    live = [d for d in _live_deals(state) if d.get('deal_id')]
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
        inq_allocs = allocs if inq_allocs is None else inq_allocs
        accounts = list(dict.fromkeys(a['account'] for a in allocs if a.get('account')))
        inq_accounts = list(dict.fromkeys(a['account'] for a in inq_allocs if a.get('account')))
        df = deal.setdefault('fields', {})
        df['account_allocations'] = copy.deepcopy(allocs)
        df['our_account_raw'] = ' / '.join(accounts) if accounts else df.get('our_account_raw')
        df['account_allocation_message_id'] = mid
        state.setdefault('_deal_supplement_allow', []).append(deal['deal_id'])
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
            _apply(d, per_deal.get(d['deal_id']) or [], items)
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
        chosen.get('kind') in ('N', 'F')
        and chosen.get('value') is not None
        and f.get('counter_yield_pct') is None
        and f.get('counter_market_quote_id') in (inq.get('related_quote_ids') or ())
    ):
        net = chosen['kind'] == 'N'
        f.update(
            yield_pct=None,
            net_price=chosen['value'] if net else None,
            full_price=None if net else chosen['value'],
            our_price_form='净价' if net else '全价',
            price_notation='NET_PRICE' if net else 'FULL_PRICE',
        )
    elif f.get('counter_yield_pct') is not None:
        f['yield_pct'] = f['counter_yield_pct']
        if f.get('counter_price_form'):
            f['our_price_form'] = f['counter_price_form']
    elif f.get('yield_pct') is not None and f.get('counter_volume_wan') is not None and inq.get('last_proposer') == 'counter':
        # 我方先问价（如 "这个22还有量吗"），对方回有量（如 "有7000"），我方拍板 "给我吧" => 对手方价格同步确认
        f['counter_yield_pct'] = f['yield_pct']
        f['counter_price_form'] = f.get('our_price_form') or '收益率'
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
    live = [q for q in state['quotes'] if q.get('status') == 'active' and q['quote_id'] not in closed]
    if referenced:
        live = [q for q in live if q['quote_id'] in refs]
        if live:
            return live
    else:
        # 老会话可能只有来源时间。沿用现券询价的时效，不用多日前未撤的行情凑数。
        def fresh(q):
            seen = q.get('updated_epoch_hours')
            if seen is None:
                src = state.get('sources', {}).get(q.get('updated_message_id') or q.get('source_message_id'), {})
                seen = _message_epoch_hours(src.get('message_time'))
            return _quote_turn(q) > cutoff and (now is None or seen is None or now - seen <= _SPOT_IDLE_HOURS)

        live = [q for q in live if fresh(q)]
    count = 3 if re.search(r'三只|三个', text) else (2 if re.search(r'两只|两个|俩', text) else None)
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
            if _blocked_price_leg(item, 'ofr' if direction == 'bid' else 'bid', issues):
                continue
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


def _inquiry_lot(candidates, refs, side, prices, volume, *, counter=False, ticket=False):
    """同券先按引用限域，再用方向、同价型价格和报量消歧。分笔成交按可用余量匹配。"""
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
                # 单据可成交在本方或对手议价上，须整组命中同一侧，不跨侧拼接。
                return any(all(p is None or _num_close(f.get(prefix + k), p) for k, p in zip(keys, prices))
                           for prefix in ('', 'counter_'))
            prefix = 'counter_' if counter or all(f.get(k) is None for k in keys) else ''
            return all(p is None or _num_close(f.get(prefix + k), p) for k, p in zip(keys, prices))
        candidates = [i for i in candidates if price_matches(i)]
    if volume is not None:
        def amount(i):
            f = i['fields']
            if ticket:
                if f.get('remaining_volume_wan') is not None:
                    return f['remaining_volume_wan']
                total = f.get('volume_wan') if f.get('volume_wan') is not None else f.get('counter_volume_wan')
                return None if total is None else total - (f.get('filled_volume_wan') or 0)
            return f.get('counter_volume_wan' if counter else 'volume_wan')
        if ticket:
            # 未报量不等于已无余量。只有唯一同向同价候选可以承接首次明确报量。
            if len(candidates) == 1 and side and has_price and amount(candidates[0]) is None:
                return candidates[0]
            candidates = [i for i in candidates if amount(i) is not None and amount(i) >= volume]
        exact = [i for i in candidates if _num_close(amount(i), volume)]
        if exact:
            candidates = exact
    return candidates[0] if len(candidates) == 1 else None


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


def _price_for_counter_size(state, message, inquiry, fields, raw_volume):
    """只把本笔刚报的收益率用于对方纯补量的议价展示，不确认成交或填正式行情。"""
    if (message.get('message_direction') != 'received' or not raw_volume
            or _strip_confirm_decor(_ack_core(message.get('raw_text', ''))) != raw_volume):
        return None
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

    def reject_confirmation(inquiry, amount, numeric_text, *, unqualified=False, partial=False, book_limit=None):
        """口头确认、带券成交尾和带量拍板都在写入之前执行同一组约束。"""
        code = None
        if _invalid_acceptance_size(numeric_text, amount):
            code = 'DEAL_VOLUME_CONFLICT'
        elif inquiry and unqualified and not referenced and _indistinguishable_offer(state, inquiry, is_sent=is_sent):
            code = 'AMBIGUOUS_INQUIRY_TARGET'
        elif amount is not None and not partial:
            limit = book_limit
            if inquiry:
                f = inquiry['fields']
                limit = f.get('counter_volume_wan') if is_sent else f.get('volume_wan')
                if not is_sent and limit is not None:
                    limit -= f.get('filled_volume_wan') or 0
                if inquiry.get('status') == 'partial_filled' and f.get('remaining_volume_wan') is not None:
                    remaining = f['remaining_volume_wan']
                    limit = remaining if limit is None else min(limit, remaining)
            if limit is not None and amount > limit + 1e-6:
                code = 'DEAL_VOLUME_CONFLICT'
        if code is None:
            return False
        issues.append({'message_id': mid, 'code': code})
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
    if is_sent and _consume_post_deal_allocation(
        state,
        message,
        s_no_emoji,
        amendment_results=amendment_results,
        current_items=current_items,
        intents=intents,
        attribution_records=attribution_records,
        target_inquiry_ids=target_inquiry_ids,
        rep=rep,
    ):
        return

    # 1b) "这几只都收了" / "这三个都点一下" / "都可以点" / "收 都给我把" / "这两个 给我吧" / "这几个也给我吧"
    sent_reference = (state.get('focus_bond_info') or {}).get('message_id') == mid
    has_formatted_quote = bool(quote_results) or same_message_quote is not None or sent_reference
    batch_take = BATCH_TAKE_RE.search(s_no_emoji) if is_sent else None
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
    if not is_sent and re.fullmatch(r'(?:all|全部|全要|都要)\s*(?:tkn|taken|要了|收了)?\s*[!！。.~～]*', s_no_emoji, re.I):
        cand_inqs = [
            i for i in _active_inquiries(state)
            if not _is_focus_closed(state, i)
            and (not referenced or _lot_is_referenced(i, refs))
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
        direction = line_dir
        is_sent = (direction == 'sent')
        line_message = message if line_dir == base_direction else {**message, 'message_direction': line_dir}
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
                # 疑问句不改价/量/方向，但句中点名的唯一债券要成为后续短句的焦点（如对方问「光大还能要吗」，我方再说「也给我吧」）
                q_ancs, _ = _match_explicit_bonds_in_text(state, '；'.join(dropped_questions))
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

        # (a2) R7: 条件预授权门闩（如 "不行就点哈"、"79也行 你看着不对就拿了吧"）
        ln_cond_kept, dropped_conds, cond_spans, ln_blanked_qc = _strip_conditional_clauses_with_spans(ln_work)
        line_had_conditional_stripped = bool(dropped_conds)
        if seg_rec is not None:
            for ca, cb in cond_spans:
                seg_rec.add_consumed(ca, cb, 'hold', seg_text_base[ca:cb])
        if dropped_conds:
            if not ln_cond_kept or not re.search(r'[0-9A-Za-z\u4e00-\u9fff]', ln_cond_kept):
                gate_reasons.append('CONDITIONAL')
                if rep is not None:
                    rep.gate('CONDITIONAL', speech_act='HOLD_CHAT')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                # R8: 无券无价条件句（如 R9 "不行就点哈"）回切到存在 has_pending_ask 的未结案询价，不改任何槽位
                pending_ask_inqs = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i) and i.get('has_pending_ask')]
                if len(pending_ask_inqs) == 1:
                    _set_focus(state, pending_ask_inqs[0]['inquiry_id'])
                attribution_records.append(('NONE', f"条件预授权句不触发拍板承接：{'；'.join(dropped_conds)[:60]}"))
                continue
            ln_work = ln_blanked_qc
            ln = ln_cond_kept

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
        if re.search('改|更正|换', ln) and _AMEND_REFUSAL.search(ln):
            gate_reasons.append('NEGATION')
            if rep is not None:
                rep.gate('NEGATION', speech_act='HOLD_CHAT')
            continue
        if _consume_strict_deal_amend_utterance(
            state, line_message, ln, amendment_results=amendment_results, deal_results=deal_results,
            current_items=current_items, intents=intents, attribution_records=attribution_records, seg_rec=seg_rec,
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
            explicit_ancs, c_anc_spans = _match_explicit_bonds_in_text(state, ln)
            bcode, bmkt, bname, c_new_spans = _extract_new_bond_from_line(ln)
            if (bcode or bname) and explicit_ancs:
                if not any(
                    (bcode and a.get('bond_code') == bcode) or (bname and a.get('bond_name') == bname)
                    for a in explicit_ancs
                ):
                    explicit_ancs = []
            c_masked = list(ln)
            for a_i, b_i in [*c_anc_spans, *c_new_spans]:
                for k_i in range(max(0, a_i), min(len(c_masked), b_i)):
                    c_masked[k_i] = ' '
            c_work = re.sub(r'(?<![0-9])0\s*$', ' ', ''.join(c_masked)) if zero_vol_cancel else ''.join(c_masked)
            c_dec_yields = [
                float(m_y.group(1))
                for m_y in re.finditer(r'(?<![0-9.])(\d+\.\d+)%?', c_work)
                if 0.3 <= float(m_y.group(1)) <= 15.0
            ]
            c_digit_toks = (
                [m_d.group(1) for m_d in re.finditer(r'(?<![0-9.])(\d{2,4})(?![0-9.%号])', c_work)]
                if not c_dec_yields
                else []
            )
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
                for inq in act_inqs:
                    if (
                        (cancel_target_inq is not None and inq['inquiry_id'] == cancel_target_inq['inquiry_id'])
                        or bkey is None
                        or _bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name')) == bkey
                        or _inquiry_matches_bond(inq, c_code_ref, c_name_ref)
                    ):
                        inq['status'] = 'cancelled'
                        inq['version'] += 1
                        inq['updated_message_id'] = mid
                        if state.get('focus_inquiry_id') == inq['inquiry_id']:
                            _set_focus(state, None)
                        target_inquiry_ids.append(inq['inquiry_id'])
                        _link_message_entity(state, mid, inq['inquiry_id'])
                        cancelled_any = True
                        for d_item in reversed(state.get('deals', [])):
                            if d_item.get('inquiry_id') == inq['inquiry_id'] and d_item.get('status') == 'matched':
                                _withdraw_deal(state, d_item, mid, target_inquiry_ids)
                                if deal_results is not None:
                                    deal_results.append(copy.deepcopy(d_item))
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
        active_hint = speech_act_hints.get(seg_rec.segment_id) if (seg_rec is not None and speech_act_hints) else None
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
            if not cf_ancs and act_sub in ('B4', 'B5') and not message.get('target_quote_id') and not (ack_ruling is not None and ack_ruling[2]):
                batch_inqs = _pending_batch(state, refs, referenced)
                if len(batch_inqs) >= 2:
                    if act_vol is not None:
                        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_BATCH_VOLUME'})
                        gate_reasons.append('NO_TARGET')
                        intents.append('ACK')
                        continue
                    speaker_tag_b = 'our' if is_sent else 'counter'
                    if act_sub == 'B4':
                        if all(bi.get('last_proposer') != speaker_tag_b for bi in batch_inqs):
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
                    elif act_sub == 'B5' and deal_results is not None and not deal_results:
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
                    opp_ack_confirm_ok = bool(
                        forced_ack_from_opp_deal_intent
                        and not inq.get('deal_locked')
                        and inf.get('our_direction') in ('bid', 'ofr')
                        and any(
                            inf.get(k) is not None
                            for k in ('yield_pct', 'net_price', 'full_price', 'counter_yield_pct', 'counter_net_price', 'counter_full_price')
                        )
                    )
                if inq is None or (not opp_ack_confirm_ok and (inq.get('last_proposer') in (None, speaker_tag) or not opp_has_offer)):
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
                if _is_focus_closed(state, inq) and not (
                    act_sub == 'B5' and inq.get('status') == 'partial_filled' and act_vol is not None
                ):
                    # 重复确认不改已锁定询价的双方原条件，也不额外生成成交。
                    gate_reasons.append('DEAL_LOCKED')
                    intents.append('ACK')
                    continue
                if reject_confirmation(inq, act_vol, ln, unqualified=not cf_ancs and lvl == 'L5_TEMPORAL_FOCUS'):
                    continue

            before_f = copy.deepcopy(inq['fields'])
            f = inq['fields']
            if act_sub == 'B5':
                # K5: 口头 done 只生成独立成交单；成交价量一律承接“对方最近一次有效提议”（2026-12-11 口径）：
                # 我方 done = 接受对手提议（我方槽对齐对手价量）；对手 done = 接受我方提议（对手槽对齐我方价量）。
                if inq.get('status') == 'partial_filled':
                    # 分笔确认量属于新成交编号，询价总量、累计核销及余额仍由正式成交单维护。
                    inq['last_proposer'] = 'counter' if is_sent else 'our'
                elif is_sent:
                    if f.get('counter_yield_pct') is not None:
                        f['yield_pct'] = f['counter_yield_pct']
                        accepted = act_vol if act_vol is not None else f.get('counter_volume_wan')
                        if accepted is not None:
                            f['volume_wan'] = accepted
                            f['remaining_volume_wan'] = max(0, accepted - (f.get('filled_volume_wan') or 0))
                        inq['last_proposer'] = 'counter'
                else:
                    if f.get('yield_pct') is not None:
                        f['counter_yield_pct'] = f['yield_pct']
                        accepted = act_vol if act_vol is not None else f.get('volume_wan')
                        if accepted is not None:
                            f['counter_volume_wan'] = accepted
                        inq['last_proposer'] = 'our'
                _enrich_inquiry_bid_ofr_highlight(inq)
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
                    if not newly_created_from_quote and before_f.get('our_direction') != 'bid' and anc is not None and anc.get('book_source') == 'received':
                        dir_flipped = before_f.get('our_direction') == 'ofr'
                        if anc.get('ofr_yield_pct') is not None and (dir_flipped or f.get('counter_yield_pct') is None):
                            f['counter_yield_pct'] = anc['ofr_yield_pct']
                        if anc.get('ofr_volume_wan') is not None and (dir_flipped or f.get('counter_volume_wan') is None):
                            f['counter_volume_wan'] = anc['ofr_volume_wan']
                elif act_sub == 'B2':
                    f['our_direction'] = 'ofr'
                    if not newly_created_from_quote and before_f.get('our_direction') != 'ofr' and anc is not None and anc.get('book_source') == 'received':
                        dir_flipped = before_f.get('our_direction') == 'bid'
                        if anc.get('bid_yield_pct') is not None and (dir_flipped or f.get('counter_yield_pct') is None):
                            f['counter_yield_pct'] = anc['bid_yield_pct']
                        if anc.get('bid_volume_wan') is not None and (dir_flipped or f.get('counter_volume_wan') is None):
                            f['counter_volume_wan'] = anc['bid_volume_wan']
                _accept_counter_terms(inq, newly_created_from_quote)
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
                our_dir_explicit = bool(
                    before_f.get('our_direction') in ('bid', 'ofr')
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
                if f.get('yield_pct') is not None and not recent_offer:
                    f['counter_yield_pct'] = f['yield_pct']
                    if f.get('our_price_form'):
                        f['counter_price_form'] = f['our_price_form']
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
            current_items.append(copy.deepcopy(inq))
            _set_focus(state, inq['inquiry_id'])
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

        # === 五阶段掩码槽位提取（账户/交割 -> 债券 -> 数量 -> 收益率/净价/全价/非标尾数 -> 方向）===
        # 注意：masked 直接建立在等长空白遮罩后的 ln_work 上，所有下标与 seg_text_base 严格 1:1 对齐！
        masked = list(ln_work)

        def mask_span(a: int, b: int, kind: str | None = None, val=None, *, field: str | None = None, side: str | None = None) -> None:
            for idx in range(max(0, a), min(len(masked), b)):
                masked[idx] = ' '
            if seg_rec is not None and kind:
                seg_rec.add_consumed(a, b, kind, val, field=field, side=side)

        # 阶段1：掩码时间戳（如 11:05）、显式期限（如 3.69Y / 4.96Y+NY）与银行托管账号长数字，提取交割方式与产品户名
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
                r'(?:改(?:清算|交割)(?:为|成|到)?|(?:清算|交割)\s*(?:改为|改成|改到|更正为))\s*(今天|明天|后天|[Tt]\s*\+\s*[0-2]|\+[0-2])',
                ''.join(masked),
            )
            if smod:
                settlement_raw = re.sub(r'\s+', '', smod.group(1)).upper()
                mask_span(smod.start(), smod.end(), 'settlement', settlement_raw)

        accounts_found = []
        for am in list(ACCOUNT_KEYWORDS_RE.finditer(''.join(masked))):
            if not re.search(r'MTN|PPN|SCP|CP|CD|永续|二级', am.group(0), re.I):
                accounts_found.append(am.group(0).strip())
                mask_span(am.start(), am.end(), 'account', am.group(0).strip())
        for gm in list(re.finditer(r'(?:(?<=放)|(?<=放在))\s*([A-Za-z\u4e00-\u9fff][A-Za-z0-9\u4e00-\u9fff\-（）()]{0,18}?\d+\s*号)', ''.join(masked))):
            if not re.search(r'MTN|PPN|SCP|CP|CD|永续|二级', gm.group(1), re.I):
                accounts_found.append(gm.group(1).strip())
                mask_span(gm.start(1), gm.end(1), 'account', gm.group(1).strip())
        account_raw = ' / '.join(dict.fromkeys(accounts_found)) if accounts_found and is_sent else None
        if accounts_found and not is_sent and not re.search(r'\d|bid|ofr|买|卖|出|收|给', ''.join(masked), re.I):
            gate_reasons.append('HOLD_CHAT')
            if 'ACK' not in intents:
                intents.append('ACK')
            continue

        # 阶段2：债券识别（先查已知债券池别名，再提取全新债券代码/名称）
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

        # 阶段3：提取现券数量（含非标黑话 2k/5k/1.1e/1ED/500w/2+1 及千位整数万元）
        volume_wan = None
        raw_vol_token = None
        vol_span: tuple[int, int] | None = None
        cur_s = ''.join(masked)
        size_evidence = cur_s
        unit_vm = re.search(r'(?:(?<=\bbid)|(?<=\bofr)|(?<=\boffer)|(?<![0-9A-Za-z.]))(\d+(?:\.\d+)?)\s*(kw|k|ed|e|w|千万|亿元|万元|亿|万)(?![A-Za-z0-9_])', cur_s, re.I)
        if unit_vm:
            volume_wan = parse_single_volume(unit_vm.group(0))
            raw_vol_token = unit_vm.group(0).strip()
            vol_span = unit_vm.span()
            mask_span(unit_vm.start(), unit_vm.end())
            if re.search(r'[kKeEwW]', raw_vol_token):
                shorthands.append({
                    'raw_token': raw_vol_token,
                    'resolved_value': volume_wan,
                    'unit': '万元',
                    'kind': 'SPOT_VOLUME',
                    'anchor_yield_pct': None,
                    'explanation': f"现券数量简写 '{raw_vol_token}' 换算为 {volume_wan:g} 万元",
                })
        else:
            split_vm = re.fullmatch(r'\s*([1-9]\s*\+\s*[1-9](?:\s*\+\s*[1-9])?)\s*', cur_s)
            if split_vm:
                volume_wan, parts = parse_volume_expr(split_vm.group(1))
                if volume_wan is not None:
                    raw_vol_token = split_vm.group(1).strip()
                    vol_span = split_vm.span(1)
                    mask_span(*split_vm.span(1))
                    shorthands.append({
                        'raw_token': raw_vol_token,
                        'resolved_value': volume_wan,
                        'unit': '万元',
                        'kind': 'SPOT_VOLUME',
                        'anchor_yield_pct': None,
                        'explanation': f"分笔数量简写 '{raw_vol_token}' 换算为 {volume_wan:g} 万元 {parts}",
                    })
            else:
                plain_vols = list(
                    re.finditer(
                        r'(?:(?<=\bbid)|(?<=\bofr)|(?<=\boffer)|(?<![0-9A-Za-z.]))(\d{1,3}(?:,\d{3})+(?:\.00)?|[1-9]\d*00)(?![0-9.%])',
                        cur_s,
                        re.I,
                    )
                )
                if plain_vols:
                    pvm = plain_vols[-1]
                    tok_v = pvm.group(1)
                    volume_wan = parse_single_volume(tok_v)
                    raw_vol_token = tok_v
                    vol_span = pvm.span()
                    mask_span(pvm.start(), pvm.end())

        # 阶段4：提取价格表达式（估值+BP / 净价 / 全价 / 标准小数收益率 / 非规范性 2~4 位尾数 / 整数收益率）
        cur_s = ''.join(masked)
        val_bp_m = re.search(r'估值\s*([+-])\s*(\d+(?:\.\d+)?)\s*(?:bp)?', cur_s, re.I)
        dual_broker_m = re.search(
            r'ofr(?:好到|退到|在)?\s*(\d+\.\d+).*?(?:你|你们|您)\s*bid\s*(\d+\.\d+)',
            ln_work,
            re.I,
        )
        # S4 / FR-02.2 / FR-06.1：对手话里单独的「你/你们/您 Bid 2.64 / 华夏理财 Bid 2.64 / 你Ofr 2.30」是替我方报的价，写我方价；
        # 对手价仍按 K3 取盘口对侧。不带价格的「你bid多少/你bid吗」不匹配。
        you_side_m = None
        if not is_sent and dual_broker_m is None:
            you_side_m = re.search(r'(?:你|你们|您)\s*(?:的\s*)?(bid|ofr|offer)\s*[:：]?\s*(\d+\.\d+)(?![0-9])', ln_work, re.I)
            if you_side_m is None:
                own_pat_ys = _own_identity_name_regex(identity_profile)
                if own_pat_ys:
                    ln_work_masked_ext = ln_work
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

        ask_ofr_m = re.search(r'询\s*(?:ofr|offer)(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', ln_work, re.I)
        our_bid_m = re.search(r'(?:我(?:方)?|实际)\s*bid(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)|(?<![A-Za-z])bid(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', ln_work, re.I)
        ask_bid_m = re.search(r'询\s*bid(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', ln_work, re.I)
        our_ofr_m = re.search(r'(?:我(?:方)?|实际)\s*(?:ofr|offer)(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)|(?<![A-Za-z])(?:ofr|offer)(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', ln_work, re.I)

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
            if (locked_inq is not None and (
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
        if is_sent and _strip_confirm_decor(ln) == '拿' and our_dir is None:
            our_dir, speaker_side = 'bid', 'bid'
        if (is_sent and not referenced and target_inq is None and target_anc and digit_tokens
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
        if referenced_target and digit_tokens:
            ref_anchor_y = _reference_price_for_anchor(reference, target_anc)
            if ref_anchor_y is not None:
                anchor_ref_y = ref_anchor_y
            if anchor_ref_y is not None:
                shorthand_cap_bp = None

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

        yield_pct = None
        counter_override_y = None
        price_notation = None
        raw_price_token = None
        adopted_yield_span: tuple[int, int] | None = None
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
            for d_idx, dtok in enumerate(digit_tokens):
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
                    r'(?:(?<![A-Za-z])done(?![A-Za-z])|(?<![市场最新昨日今日二级中介外围同业未没不])成交)(?:吧|了|哈|哦|呀)?(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|\s*\d{3,6})?\s*[!！。.~～]*$',
                    ln,
                    re.I,
                )
            )
        )
        has_take_confirm = (
            not line_had_conditional_stripped
            and (
                (is_sent and bool(re.search(r'给我[吧了呀ba~～]*|给偶[吧了呀~～]*|要了|收了|给你[吧了呀~～]*|(?<![A-Za-z])(?:tkn|taken|gvn|given)(?![A-Za-z])', ln, re.I)))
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
        has_any_slot = any(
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
        ) or bool(explicit_ancs) or has_done_tail or (bool(deal_ex_flag or deal_cp_name) and bool(_live_deals(state)))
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
            and not re.search(r'你\s*(?:bid|ofr)|给你|给我|(?<![A-Za-z])(?:tkn|taken|gvn|given)(?![A-Za-z])', ln, re.I)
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
        eff_code = new_code or (target_anc or {}).get('bond_code') or (target_inq['fields'].get('bond_code') if target_inq else None)
        eff_mkt = new_mkt or (target_anc or {}).get('market') or (target_inq['fields'].get('market') if target_inq else infer_market(eff_code or ''))
        eff_name = new_name or (target_anc or {}).get('bond_name') or (target_inq['fields'].get('bond_name') if target_inq else None)

        # 情况 A：对手方发来含明确券码/券名的单行新报价且当前无该券活跃询价（不含『给你/给我』定向意向）
        directed_intent = bool(re.search(r'给你|给我', ln))
        publish_sale = sale and (eff_code or eff_name)
        if not is_sent and (publish_sale or ((new_code or new_name) and target_inq is None)) and not has_done_tail and not directed_intent:
            q_side = speaker_side or 'ofr'
            q_single = {
                'bond_code': eff_code,
                'market': eff_mkt,
                'bond_name': eff_name,
                'tenor_raw': None,
                'exercise_flag': '行权' if '行权' in ln else ('到期' if '到期' in ln else None),
                'quote_side': q_side,
                'bid_yield_pct': yield_pct if q_side == 'bid' else None,
                'ofr_yield_pct': yield_pct if q_side != 'bid' else None,
                'bid_volume_wan': volume_wan if q_side == 'bid' else None,
                'ofr_volume_wan': volume_wan if q_side != 'bid' else None,
                'bid_volume_parts_wan': [volume_wan] if (q_side == 'bid' and volume_wan) else [],
                'ofr_volume_parts_wan': [volume_wan] if (q_side != 'bid' and volume_wan) else [],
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
            q_ent = _ingest_market_quote(state, q_single, line_message, quote_results, amendment_results, current_items,
                                         intents, target_inquiry_ids=target_inquiry_ids if publish_sale else None)
            target_quote_ids.append(q_ent['quote_id'])
            if seg_rec is not None:
                seg_rec.target_refs.append(q_ent['quote_id'])
                seg_rec.speech_act = 'QUOTE_PROPOSE'
                seg_rec.written_fields.append('quote')
            attribution_records.append(('NEW_ENTITY', f"新增对手方单券行情 {eff_code or ''} {eff_name or ''}".strip()))
            continue

        prices = (yield_pct, net_price, full_price)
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
            if explicit_lot:
                candidates = [i for i in candidates if i.get('updated_message_id') != mid and _num_close(i['fields'].get('volume_wan'), volume_wan)]
                target_inq = _inquiry_lot(candidates, refs, our_dir, prices, volume_wan)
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
        if volume_wan is not None or has_done_tail or has_take_confirm or partial_take or re.search(r'(?<![a-z])done|我点|给我|给你', ln, re.I):
            book_limit = None
            if is_sent and not target_inq and target_anc and target_anc.get('book_source') == 'received':
                book_limit = target_anc.get('bid_volume_wan' if our_dir == 'ofr' else 'ofr_volume_wan')
            if reject_confirmation(
                target_inq, volume_wan, size_evidence,
                unqualified=(has_take_confirm or has_done_tail or partial_take) and not (
                    new_code or new_name or explicit_ancs or any(p is not None for p in prices)
                ),
                partial=not has_done_tail and not (has_take_confirm and not partial_take), book_limit=book_limit,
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
        new_inquiry_speech = bool(tranche or _NEW_INQUIRY_VOLUME_RE.search(ln))
        # RULE-P1-3：无父询价的独立中介成交单（inquiry_id=None）支持两种合法改成交入口：
        # (1) 引用回复该成交或前置声明改成交；(2) 明确改量/改清算/改行权/改对手话语。债券、价格、方向不可改。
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
                        d for d in _live_deals(state)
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
                    _AMEND_DEAL_VOLUME_RE.search(ln)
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
                if st_authorized:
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
                            not _volume_fits(state, standalone_hit, volume_wan) or re.search(r'(?<![\d.])-\s*\d+', ln)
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
            prior = next((d for d in reversed(_live_deals(state)) if _deal_bond_same(d['fields'], stated)), None)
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
                and (referenced or _AMEND_DEAL_VOLUME_RE.search(ln))):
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
        amend_volume_speech = bool(_AMEND_DEAL_VOLUME_RE.search(ln)) and not new_inquiry_speech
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
        force_reopen = bool(same_msg_multi_leg or new_order_after_lock or sell_as_new)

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
            if identity_same and deal_hit is not None and amendable and amend_authorized and not new_inquiry_speech:
                if volume_wan is not None and (
                    not _volume_fits(state, deal_hit, volume_wan) or re.search(r'(?<![\d.])-\s*\d+', ln)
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
            if is_sent:
                if our_dir:
                    f['our_direction'] = our_dir
                if counter_override_y is not None:
                    f['counter_yield_pct'] = counter_override_y
                    raw_tok_map['counter_yield_pct'] = (str(counter_override_y), 'ABSOLUTE')
                # R7 部分拍板：我方说 "点3000吧"（未带新价格，但点对手方对峙价）时采纳对手方 counter_yield_pct
                if partial_take:
                    is_partial_confirm = True
                    if yield_pct is None and f.get('counter_yield_pct') is not None:
                        f['yield_pct'] = f['counter_yield_pct']
                if yield_pct is not None:
                    f['yield_pct'] = yield_pct
                    f['our_price_form'] = '收益率'
                    f['price_notation'] = price_notation or f.get('price_notation') or 'ABSOLUTE'
                    f['raw_price_token'] = raw_price_token
                    raw_tok_map['yield_pct'] = (raw_price_token, price_notation)
                if net_price is not None:
                    f['net_price'] = net_price
                    f['our_price_form'] = '净价'
                    if yield_pct is None:
                        f['price_notation'] = 'NET_PRICE'
                        f['raw_price_token'] = raw_price_token
                    raw_tok_map['net_price'] = (raw_price_token, 'NET_PRICE')
                if full_price is not None:
                    f['full_price'] = full_price
                    f['our_price_form'] = '全价'
                    if yield_pct is None:
                        f['price_notation'] = 'FULL_PRICE'
                        f['raw_price_token'] = raw_price_token
                if volume_wan is not None:
                    f['volume_wan'] = volume_wan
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
                    if yield_pct is not None:
                        f['counter_yield_pct'] = yield_pct
                        f['counter_price_form'] = '收益率'
                        raw_tok_map['counter_yield_pct'] = (raw_price_token, price_notation)
                        if not is_trial:
                            target_inq['firm_counter_yield_pct'] = yield_pct
                    if net_price is not None:
                        f['counter_net_price'] = net_price
                        if f.get('net_price') is None:
                            f['net_price'] = net_price
                        f['counter_price_form'] = '净价'
                        raw_tok_map['counter_net_price'] = (raw_price_token, 'NET_PRICE')
                    if full_price is not None:
                        f['counter_full_price'] = full_price
                        if f.get('full_price') is None:
                            f['full_price'] = full_price
                        f['counter_price_form'] = '全价'
                        raw_tok_map['counter_full_price'] = (raw_price_token, 'FULL_PRICE')
                    if volume_wan is not None:
                        f['counter_volume_wan'] = volume_wan
                        target_inq['last_vol_proposer'] = 'counter'
                        raw_tok_map['counter_volume_wan'] = (raw_vol_token, None)
                        # 对手已有价时保留。仅补量承接的价格属于议价，不能升级成明确的对手实盘。
                        if (
                            yield_pct is None
                            and f.get('counter_yield_pct') is None
                            and f.get('yield_pct') is not None
                            and re.search(r'给|可以|能出', ln)
                        ):
                            f['counter_yield_pct'] = f['yield_pct']
                            target_inq['firm_counter_yield_pct'] = f['yield_pct']
                        elif not referenced and not issues and not gate_reasons and volume_wan > 0:
                            carry = _price_for_counter_size(state, message, target_inq, before_f, raw_vol_token)
                            if carry is not None:
                                f['counter_yield_pct'] = carry
                                f['counter_price_form'] = '收益率'
                    if (yield_pct is not None and not is_trial) or volume_wan is not None or net_price is not None or full_price is not None:
                        target_inq['last_proposer'] = 'counter'
                        target_inq.pop('has_pending_ask', None)
                if not target_inq.get('counterparty_sender_id') and line_message.get('sender_id'):
                    target_inq['counterparty_sender_id'] = line_message.get('sender_id')
                if settlement_raw:
                    f['settlement_raw'] = settlement_raw
                    enrich_delivery_date_fields(f, message.get('message_time'))

            if has_take_confirm:
                target_inq['status'] = 'matched'
                if f.get('yield_pct') is None and f.get('counter_yield_pct') is not None:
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
                elif f.get('yield_pct') is not None and f.get('counter_yield_pct') == f.get('yield_pct'):
                    target_inq['status'] = 'matched'
            elif has_done_tail:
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

            if has_done_tail and deal_results is not None and not deal_results:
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
            if not eff_code and not eff_name and not is_standalone_trade_tuple:
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                continue
            if not eff_code and not eff_name and is_standalone_trade_tuple:
                attr_level = 'NEW_ENTITY'
                attr_reason = '直接提取现券报价/交割要素（待绑定具体现券）'
            # 新挂单可以沿用券标识，不能绑定已经结案的旧档。
            anchor_qid = (target_anc or {}).get('last_quote_id')
            closed_quote = bool(anchor_qid and anchor_qid in _closed_quote_ids(state))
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
                if yield_pct is not None:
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
                    'net_price': net_price if is_sent else (cnt_net_p if cnt_net_p is not None else net_price),
                    'full_price': full_price if is_sent else (cnt_full_p if cnt_full_p is not None else full_price),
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
            if line_has_pending_ask or (is_sent and AVAILABILITY_ASK_RE.search(seg_text_base)):
                inq['has_pending_ask'] = True
            enrich_delivery_date_fields(inq['fields'], message.get('message_time'))
            # 行情快照只供展示。与原档解绑不应擦掉可追溯的历史盘口。
            _stamp_counter_market_from_anchor(state, inq, target_anc)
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
    'counterparty_name', 'counterparty_from_session', 'seller_raw', 'buyer_raw', 'settlement_raw', 'clearing_time',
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
    m = re.search(r'(?<!\d)(\d{1,2})[.\-/月](\d{1,2})(?!\d)', s)
    if m:
        date = f'{int(m.group(1)):02d}.{int(m.group(2)):02d}'
    else:
        rel = {'今天': 0, '今日': 0, '明天': 1, '明日': 1, '后天': 2}
        for w, off in rel.items():
            if w in s and message_time:
                try:
                    from datetime import timedelta
                    base = datetime.fromisoformat(str(message_time).replace('Z', '+00:00'))
                    d = (base + timedelta(days=off)).date()
                    date = f'{d.month:02d}.{d.day:02d}'
                except (ValueError, TypeError):
                    date = None
                break
    sp = re.search(r'\+\s*(\d)', s)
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


def _deal_bond_same(deal_fields: dict, deal_dict: dict) -> bool:
    c1 = split_code_market(deal_fields['bond_code'])[0] if deal_fields.get('bond_code') else None
    c2 = split_code_market(deal_dict['bond_code'])[0] if deal_dict.get('bond_code') else None
    if c1 and c2:
        a, b = deal_fields.get('market'), deal_dict.get('market')
        return c1 == c2 and (not a or not b or a == b)
    n1, n2 = _norm_deal_bond_name(deal_fields.get('bond_name')), _norm_deal_bond_name(deal_dict.get('bond_name'))
    return bool(n1 and n2 and n1 == n2)


_CP_ENTITY_SUBSIDIARY_TAGS = (
    '理财', '资管', '资产管理', '基金', '信托', '租赁', '金租', '保险', '人寿', '财险', '期货', '消费金融', '消金',
)


def _counterparty_names_compatible(cp: str, other: str) -> bool:
    """RULE-P1-1：允许简称与法定全称互包含（如『兴银理财』↔『兴银理财有限责任公司』），
    但排除母行与子公司牌照差异（如『甲银行』vs『甲银行理财』）。"""
    if not cp or not other or cp == other:
        return True
    if cp not in other and other not in cp:
        return False
    longer, shorter = (other, cp) if len(other) >= len(cp) else (cp, other)
    extra = longer.replace(shorter, '', 1)
    return not any(tag in extra for tag in _CP_ENTITY_SUBSIDIARY_TAGS)


def _ticket_terms_match(state: dict, deal: dict, ticket: dict, message: dict) -> bool:
    """确认与撤回共用同一组明示条件。缺失字段可以补全，冲突字段不能互相覆盖。"""
    fields = deal['fields']
    if not _ticket_identity_matches(fields, ticket) or not _num_close(fields.get('volume_wan'), ticket.get('volume_wan')):
        return False
    cp = _norm_cp_name(fields.get('counterparty_name'))
    other = _norm_cp_name(ticket.get('counterparty_name'))
    # 仅会话占位信息透明，单据明确写出的对手须逐项比较。
    if fields.get('counterparty_from_session') or (
        deal.get('confirmation_stage') == 'oral_done' and cp == _norm_cp_name(message.get('counterparty_name'))
    ):
        cp = ''
    if cp and other and not _counterparty_names_compatible(cp, other):
        return False
    return not _settlement_conflict(
        _norm_settlement_key(fields.get('settlement_raw') or fields.get('clearing_time'), _deal_message_time(state, deal)),
        _norm_settlement_key(ticket.get('settlement_raw') or ticket.get('clearing_time'), message.get('message_time')),
    )


def _credited_volume(deal: dict, stated) -> float:
    """汇总单可能只是核对，不会把同一笔量再次记入询价。老状态按原有确认阶段兼容。"""
    if 'credited_volume_wan' in deal:
        return float(deal['credited_volume_wan'])
    if any(c.get('stage') in ('broker_ticket', 'summary_ticket') for c in _deal_chain(deal)):
        return float(stated or 0)
    return 0.0


def _volume_fits(state, deal, quantity):
    if quantity <= 0:
        return False
    inq = _inquiry_by_id(state, deal.get('inquiry_id'))
    if not inq or not inq['fields'].get('volume_wan'):
        return True
    f = inq['fields']
    old = _credited_volume(deal, deal['fields'].get('volume_wan'))
    other = max(0, (f.get('filled_volume_wan') or 0) - old)
    # 唯一一笔已入账成交允许明确改量，原询价量锁定。分笔时不能侵占另一笔的核销量。
    return other == 0 or other + quantity <= f['volume_wan'] + 1e-6


def _withdraw_deal(state: dict, deal: dict, mid: str, targets: list[str]) -> None:
    """只撤当前编号；核销量按其曾记入的量冲回，不动同券的其他询价。"""
    deal.update(status='withdrawn', withdrawn_message_id=mid, updated_message_id=mid,
                counts_as_deal=False, version=int(deal.get('version') or 1) + 1)
    if state.get('pending_deal_amend_id') == deal['deal_id']:
        state.pop('pending_deal_amend_id')
    _link_message_entity(state, mid, deal['deal_id'])
    inq = _inquiry_by_id(state, deal.get('inquiry_id'))
    if not inq:
        return
    targets.append(inq['inquiry_id'])
    _link_message_entity(state, mid, inq['inquiry_id'])
    if any(c.get('stage') in ('broker_ticket', 'summary_ticket') for c in _deal_chain(deal)):
        f = inq['fields']
        filled = max(0.0, (f.get('filled_volume_wan') or 0.0) - _credited_volume(deal, deal['fields'].get('volume_wan')))
        f['filled_volume_wan'] = filled
        f['remaining_volume_wan'] = max(0.0, (f.get('volume_wan') or f.get('counter_volume_wan') or 0.0) - filled)
        inq['status'] = 'matched' if not filled else ('partial_filled' if f['remaining_volume_wan'] else 'filled')
    inq['deal_locked'] = _inquiry_has_deal(state, inq)
    inq['updated_message_id'] = mid
    inq['version'] += 1


def _confirm_chain_target(state: dict, deal_dict: dict, message: dict | None = None,
                          *, target: dict | None = None) -> dict | None:
    """确认链：机器人确认单或中介成交单与会话里一笔有效成交的债券、方向、价格、量都一致时，确认那一笔，不新开成交编号。
    交易对手、清算两边都写了且不一致时不吸收（只有一边有时由确认单补上）。
    每笔成交最多吸收一张中介成交单：已被中介成交单确认（或本身由中介成交单生成）的成交，不再吸收新的中介成交单。
    单券汇总单不参与。取最近一笔符合条件的成交。"""
    stage = deal_dict.get('confirmation_stage')
    if stage not in _CHAIN_ROBOT_STAGES + _CHAIN_BROKER_STAGES:
        return None
    v = deal_dict.get('volume_wan')
    if v is None or not any(deal_dict.get(k) is not None for k in ('yield_pct', 'net_price', 'full_price')):
        return None
    refs = _lot_reference_ids(message, _build_reference_context(state, message)) if message and target is None else set()
    for deal in ([target] if target is not None else reversed(_live_deals(state))):
        if refs and not _lot_is_referenced(deal, refs):
            continue
        if not deal_dict.get('our_direction') or not _ticket_terms_match(state, deal, deal_dict, message or {}):
            continue
        stages = [c.get('stage') for c in _deal_chain(deal)]
        if stage in _CHAIN_BROKER_STAGES and any(s in _CHAIN_BROKER_STAGES for s in stages):
            continue
        return deal
    return None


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
) -> None:
    """把确认单并入已有成交：状态待成交→已成交，补充对手、清算、行权等非锁定字段；债券、价格、方向、量不动。"""
    mid = message['message_id']
    stage = deal_dict.get('confirmation_stage')
    chain = list(_deal_chain(deal))
    had_fill = any(c.get('stage') in ('broker_ticket', 'summary_ticket') for c in chain)
    chain.append({'stage': stage, 'message_id': mid})
    deal['confirmation_chain'] = chain
    f = deal.setdefault('fields', {})
    for k in ('counterparty_name', 'seller_raw', 'buyer_raw', 'tenor_raw', 'broker_raw', 'leg_no'):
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

    inq = _inquiry_by_id(state, deal.get('inquiry_id')) if deal.get('inquiry_id') else None
    if inq is not None:
        if stage in _CHAIN_BROKER_STAGES and not had_fill:
            d_vol = f.get('volume_wan') or 0.0
            deal['credited_volume_wan'] = d_vol
            new_filled = (inq['fields'].get('filled_volume_wan') or 0.0) + d_vol
            inq['fields']['filled_volume_wan'] = new_filled
            target_vol = inq['fields'].get('volume_wan') or d_vol
            rem = max(0.0, target_vol - new_filled)
            inq['fields']['remaining_volume_wan'] = rem
            inq['status'] = 'filled' if rem <= 1e-6 else 'partial_filled'
        elif inq.get('status') not in ('partial_filled', 'filled'):
            inq['status'] = 'matched'
        inq['deal_locked'] = True
        inq.pop('has_pending_ask', None)
        if f.get('counterparty_name'):
            inq['fields']['counterparty_institution_raw'] = f['counterparty_name']
            inq['fields']['counterparty_institution_from_session'] = False
        inq['version'] += 1
        inq['updated_message_id'] = mid
        if mid not in inq['source_message_ids']:
            inq['source_message_ids'].append(mid)
        target_inquiry_ids.append(inq['inquiry_id'])
        _link_message_entity(state, mid, inq['inquiry_id'])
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
        f"确认链：{stage} 与成交 {deal['deal_id']} 的债券、方向、价格、量一致，确认同一笔成交，不新开成交编号",
    ))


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
) -> None:
    """摄入成交回执或首次/二次确认单，自动关联合并询价单成交进度（partial_filled -> filled）。"""
    mid = message['message_id']
    volume = deal_dict.get('volume_wan')
    if volume is not None and volume <= 0:
        issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
        return
    amend_target, conflict = _ticket_amend_target(state, message, deal_dict)
    if conflict:
        issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
        attribution_records.append(('UNRESOLVED', '改成交的目标不唯一或券价方向冲突，保留原成交'))
        if 'CHAT' not in intents:
            intents.append('CHAT')
        return
    # 引用只限缩候选。未改要素的首张确认单仍须补齐确认链和已成交量。
    chain_target = _confirm_chain_target(state, deal_dict, message, target=amend_target)
    if volume is not None and (chain_target or amend_target) and not _volume_fits(state, chain_target or amend_target, volume):
        issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
        return
    if chain_target is not None:
        state.pop('pending_deal_amend_id', None)
        _absorb_confirmation_ticket(
            state, chain_target, deal_dict, message, deal_results, current_items, intents, target_inquiry_ids, attribution_records,
        )
        return
    if amend_target is not None:
        ticket_stage = deal_dict.get('confirmation_stage')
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
            settlement_raw=deal_dict.get('settlement_raw'),
            exercise_flag=deal_dict.get('exercise_flag'),
            counterparty_name=deal_dict.get('counterparty_name'),
            seller_raw=deal_dict.get('seller_raw'),
            buyer_raw=deal_dict.get('buyer_raw'),
            attribution_level='L2_REPLY_REFERENCE',
        )
        if not changed and not should_promote:
            return
        if should_promote:
            # RULE-P1-2：改成交同时携带更高级确认单（broker_ticket / robot_confirm）时，
            # 推进 oral_done -> confirmed/broker_ticket、追加确认链并核销询价已成交量，避免后续重复成交单被再次吸收。
            state.pop('pending_deal_amend_id', None)
            cur_chain.append({'stage': ticket_stage, 'message_id': mid})
            amend_target['confirmation_chain'] = cur_chain
            af = amend_target.setdefault('fields', {})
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
            state['last_closed_stage'] = ticket_stage
            inq_a = _inquiry_by_id(state, amend_target.get('inquiry_id')) if amend_target.get('inquiry_id') else None
            if inq_a is not None:
                if ticket_stage in _CHAIN_BROKER_STAGES and not had_fill:
                    d_vol_a = af.get('volume_wan') or 0.0
                    amend_target['credited_volume_wan'] = d_vol_a
                    new_filled_a = (inq_a['fields'].get('filled_volume_wan') or 0.0) + d_vol_a
                    inq_a['fields']['filled_volume_wan'] = new_filled_a
                    target_vol_a = inq_a['fields'].get('volume_wan') or d_vol_a
                    rem_a = max(0.0, target_vol_a - new_filled_a)
                    inq_a['fields']['remaining_volume_wan'] = rem_a
                    inq_a['status'] = 'filled' if rem_a <= 1e-6 else 'partial_filled'
                elif inq_a.get('status') not in ('partial_filled', 'filled'):
                    inq_a['status'] = 'matched'
                inq_a['deal_locked'] = True
                inq_a.pop('has_pending_ask', None)
                if af.get('counterparty_name'):
                    inq_a['fields']['counterparty_institution_raw'] = af['counterparty_name']
                    inq_a['fields']['counterparty_institution_from_session'] = False
                inq_a['version'] = int(inq_a.get('version') or 1) + 1
                inq_a['updated_message_id'] = mid
                if mid not in inq_a['source_message_ids']:
                    inq_a['source_message_ids'].append(mid)
                target_inquiry_ids.append(inq_a['inquiry_id'])
                _link_message_entity(state, mid, inq_a['inquiry_id'])
        deal_results.append(copy.deepcopy(amend_target))
        current_items.append(copy.deepcopy(amend_target))
        _link_message_entity(state, mid, amend_target['deal_id'])
        if 'DEAL_AMEND' not in intents:
            intents.append('DEAL_AMEND')
        attribution_records.append((
            'L2_REPLY_REFERENCE',
            f"引用或已声明改成交，更新 {amend_target['deal_id']} 的量或对手，不新开成交编号",
        ))
        return
    deal_id = _alloc_id(state, 'deal', 'sd')
    bkey = _bond_key(deal_dict.get('bond_code'), deal_dict.get('bond_name'))

    def _norm_exact_deal_bond_name(name: str | None) -> str:
        return re.sub(r'\s+|\([^()]*\)|BC$', '', str(name or '')).upper()

    deal_code_clean = split_code_market(deal_dict['bond_code'])[0] if deal_dict.get('bond_code') else None
    deal_name_norm = _norm_exact_deal_bond_name(deal_dict.get('bond_name'))
    is_robot_stage = deal_dict.get('confirmation_stage') in ('first_confirm', 'double_confirm', 'robot_confirm')

    matched_inq = None
    attr_lvl, attr_rsn = 'NEW_ENTITY', '独立成交明细接入'
    # 口语焦点关闭不等于核销完成。单档和多档均须通过身份及余量校验。
    same_bond = [i for i in state['inquiries'] if _deal_bond_same(i['fields'], deal_dict)]
    candidates = [i for i in same_bond if i.get('status') not in ('cancelled', 'expired', 'filled')]
    refs = _lot_reference_ids(message, _build_reference_context(state, message))
    matched_inq = _inquiry_lot(
        candidates, refs, deal_dict.get('our_direction'),
        (deal_dict.get('yield_pct'), deal_dict.get('net_price'), deal_dict.get('full_price')),
        deal_dict.get('volume_wan'), ticket=True,
    )
    if matched_inq is not None:
        attr_lvl = 'L2_REPLY_REFERENCE' if refs else 'L1_EXPLICIT_BOND'
        attr_rsn = f"成交{('券码' if deal_code_clean and matched_inq['fields'].get('bond_code') else '债券简称')}匹配询价单 {matched_inq['inquiry_id']}"
    # 2. 仅在机器人确认单券码笔误但完整规范化券名（含年份与期次）100% 相等时允许回退匹配
    if not same_bond and not refs and is_robot_stage and deal_name_norm:
        named = [
            i for i in state['inquiries']
            if i.get('status') not in ('cancelled', 'expired', 'filled')
            and deal_name_norm == _norm_exact_deal_bond_name(i['fields'].get('bond_name'))
            and not (deal_dict.get('market') and i['fields'].get('market')
                     and deal_dict['market'] != i['fields']['market'])
        ]
        matched_inq = _inquiry_lot(named, set(), deal_dict.get('our_direction'),
                                   (deal_dict.get('yield_pct'), deal_dict.get('net_price'), deal_dict.get('full_price')),
                                   volume, ticket=True)
        if matched_inq:
            attr_lvl = 'L1_EXPLICIT_BOND'
            attr_rsn = f"机器人确认单完整债券简称和交易条件匹配询价单 {matched_inq['inquiry_id']}"
    # 3. S6 保守回退（如 R197 询价「21中国信达债01」↔ 成交单「22中国信达债01 092280003」）：
    #    只有候选唯一、询价无券码、状态 matched、去掉两位年份后券名相同、价量方向与成交单完全一致时才挂上，
    #    并用成交单的券码券名回写询价。
    if not same_bond and not refs and matched_inq is None and deal_name_norm:
        fb_cands = _deal_fallback_inquiry_candidates(state, deal_dict, deal_name_norm, _norm_exact_deal_bond_name)
        if len(fb_cands) == 1:
            matched_inq = fb_cands[0]
            attr_lvl = 'L1_EXPLICIT_BOND'
            attr_rsn = (
                f"成交单券名年份与询价单 {matched_inq['inquiry_id']} 不同，但去年份后券名、价、量、方向完全一致且候选唯一，"
                f"按成交单券码券名回写"
            )
            if deal_dict.get('bond_name'):
                matched_inq['fields']['bond_name'] = deal_dict['bond_name']

    rel_qid = None
    credited = 0.0
    if matched_inq is not None:
        if deal_code_clean and not matched_inq['fields'].get('bond_code'):
            matched_inq['fields']['bond_code'] = deal_code_clean
            matched_inq['fields']['market'] = deal_dict.get('market') or infer_market(deal_code_clean)
        rel_qid = (matched_inq.get('related_quote_ids') or [None])[-1]
        stage = deal_dict.get('confirmation_stage')
        d_vol = deal_dict.get('volume_wan') or 0.0
        # K5 / R8 第6条：成交与询价分离——询价只改状态、已成交量与剩余量并置 deal_locked=True，绝不回填覆盖询价价量！
        if stage in ('broker_ticket', 'summary_ticket') and d_vol > 0:
            prev_filled = matched_inq['fields'].get('filled_volume_wan') or 0.0
            if stage == 'summary_ticket' and prev_filled >= d_vol:
                new_filled = prev_filled
            else:
                new_filled = prev_filled + d_vol
            credited = new_filled - prev_filled
            matched_inq['fields']['filled_volume_wan'] = new_filled
            target_vol = matched_inq['fields'].get('volume_wan') or d_vol
            rem = max(0.0, target_vol - new_filled)
            matched_inq['fields']['remaining_volume_wan'] = rem
            matched_inq['status'] = 'filled' if rem <= 1e-6 else 'partial_filled'
        else:
            if matched_inq.get('status') not in ('partial_filled', 'filled'):
                matched_inq['status'] = 'matched'
        matched_inq['deal_locked'] = True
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
    if not enriched_deal.get('tenor_raw'):
        enriched_deal['tenor_raw'] = inq_f.get('tenor_raw') or (anc_for_deal or {}).get('tenor_raw')
    ex_f = enriched_deal.get('exercise_flag')
    enriched_deal['exercise_type'] = ex_f
    enriched_deal['is_exercise'] = True if ex_f == '行权' else (False if ex_f == '到期' else None)
    if not enriched_deal.get('our_direction'):
        enriched_deal['our_direction'] = inq_f.get('our_direction')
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
        enriched_deal['counterparty_name'] = (
            inq_f.get('counterparty_institution_raw')
            or message.get('counterparty_name')
        )
        if enriched_deal['counterparty_name'] and enriched_deal['counterparty_name'] == message.get('counterparty_name'):
            enriched_deal['counterparty_from_session'] = True

    deal_entity = {
        'deal_id': deal_id,
        'inquiry_id': matched_inq['inquiry_id'] if matched_inq else None,
        'credited_volume_wan': credited,
        'quote_id': rel_qid,
        'status': 'confirmed',
        'source_message_id': mid,
        'confirmation_stage': deal_dict.get('confirmation_stage'),
        'confirmation_chain': [{'stage': deal_dict.get('confirmation_stage'), 'message_id': mid}],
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


def _deal_fallback_inquiry_candidates(state: dict, deal_dict: dict, deal_name_norm: str, norm_fn) -> list[dict]:
    """S6：成交单挂询价的保守回退候选。任一条件不满足就不算候选。"""
    def _strip_year(name: str) -> str:
        return re.sub(r'^\d{2}', '', name or '')

    deal_core = _strip_year(deal_name_norm)
    if len(deal_core) < 3 or deal_dict.get('yield_pct') is None or deal_dict.get('volume_wan') is None:
        return []
    deal_dir = deal_dict.get('our_direction')
    cands = []
    for inq in state.get('inquiries') or []:
        if inq.get('status') != 'matched':
            continue
        f = inq.get('fields') or {}
        if f.get('bond_code'):
            continue
        inq_norm = norm_fn(f.get('bond_name'))
        if not inq_norm or inq_norm == deal_name_norm or _strip_year(inq_norm) != deal_core:
            continue
        if not _num_close(f.get('yield_pct'), deal_dict.get('yield_pct')):
            continue
        inq_vol = f.get('volume_wan') if f.get('volume_wan') is not None else f.get('counter_volume_wan')
        if not _num_close(inq_vol, deal_dict.get('volume_wan')):
            continue
        if deal_dir and f.get('our_direction') and deal_dir != f.get('our_direction'):
            continue
        cands.append(inq)
    return cands


def _is_counter_directed_single_quote(state: dict, message: dict, mq: dict, remaining_utterance: str | None) -> bool:
    """S2：对手发一只券、单边、写明出/卖/要/收且有价有量的单行推券，算定向提议。

    不建单的情形（K2 / RECEIVED_FALSE_INQUIRY 门禁）：我方发的、多券或编号批量、双边斜杠盘口、带估值/票面/评级等行情元数据、
    没有方向词（默认 ofr）、缺价或缺量、同消息还有口语尾句（交给口语层处理）、该券已有在谈询价。
    """
    if (message.get('message_direction') or 'received') != 'received':
        return False
    if mq.get('side_source') != 'explicit':
        return False
    side = mq.get('quote_side')
    if side not in ('bid', 'ofr'):
        return False
    y = mq.get('bid_yield_pct') if side == 'bid' else mq.get('ofr_yield_pct')
    v = mq.get('bid_volume_wan') if side == 'bid' else mq.get('ofr_volume_wan')
    if y is None or v is None:
        return False
    if any(mq.get(k) is not None for k in ('valuation_cnbd', 'valuation_csi', 'coupon_pct', 'rating_raw')):
        return False
    ev = str(mq.get('evidence_text') or '')
    if '/' in ev or re.search(r'中债|中证|票面|久期|发行量|余额|到期日|行权日|出给|请示', ev):
        return False
    if len([ln for ln in str(message.get('raw_text') or '').splitlines() if ln.strip()]) != 1:
        return False
    # 同行两券（两个不同券码）一律不建单，即使解析器只切出一条
    raw_codes = {c.upper() for c in re.findall(r'(?<![0-9A-Za-z])\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?(?![0-9])', str(message.get('raw_text') or ''), re.I)}
    if len({split_code_market(c)[0] for c in raw_codes}) >= 2:
        return False
    if remaining_utterance and not _COUNTER_DIRECTED_TAIL_DECOR_RE.fullmatch(remaining_utterance):
        return False
    if not (mq.get('bond_code') or mq.get('bond_name')):
        return False
    if any(_inquiry_matches_bond(i, mq.get('bond_code'), mq.get('bond_name')) for i in _active_inquiries(state)):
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
            'counter_net_price': None,
            'counter_full_price': None,
            'our_price_form': '收益率',
            'counter_price_form': '收益率',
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


def _compaction_protected_deal_ids(state: dict) -> set[str]:
    """状态压缩时永不淘汰的成交单：待改口/改口回执所指的成交，以及仍在等确认链的未终结成交（口头 done 等 matched）。"""
    ids = {str(state[k]) for k in ('pending_deal_amend_id', 'amendment_receipt_id') if state.get(k)}
    for d in state.get('deals') or []:
        if d.get('status') == 'matched' and d.get('deal_id'):
            ids.add(str(d['deal_id']))
    return ids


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
    active_statuses = {'inquiring', 'negotiating', 'matched', 'partial_filled'}
    cur_k = str(current_mid) if current_mid else ''
    inqs = state.get('inquiries') or []
    act_inqs = [i for i in inqs if i.get('status') in active_statuses]
    terminal_qids = {
        qid for i in inqs if i.get('status') not in active_statuses for qid in i.get('related_quote_ids') or []
    }
    term_inqs = [i for i in inqs if i.get('status') not in active_statuses][-10:]
    # 待确认/待改口的成交单、焦点询价与本轮触达/链接询价永不淘汰，避免确认链重复建单、门闩或焦点引用悬空。
    protected_deal_ids = _compaction_protected_deal_ids(state)
    deal_inq_ids = {
        str(d.get('inquiry_id')) for d in (state.get('deals') or [])
        if d.get('deal_id') in protected_deal_ids and d.get('inquiry_id')
    }
    cur_link_eids = (
        {str(e) for e in ((state.get('message_quote_links') or {}).get(cur_k) or []) if e}
        if cur_k else set()
    )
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

    # 渐进式兜底淘汰：若序列化后仍 > max_chars，逐步削减最老的非活跃历史项直至 < max_chars
    def _dump_len() -> int:
        return len(json.dumps(state, ensure_ascii=False, allow_nan=False, separators=(',', ':')))

    if _dump_len() <= max_chars:
        over_budget = False
    else:
        # 优先省去可选字段的空值，避免为重复空槽淘汰有效引用。限于读写按 get 取值的业务字段。
        for item in [*state['inquiries'], *state['quotes']]:
            item['fields'] = {k: v for k, v in item['fields'].items() if v is not None and v != []}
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
            if d.get('inquiry_id') and d.get('status') not in ('withdrawn', 'cancelled')
        }
        term_indices = [
            idx for idx, i in enumerate(state['inquiries'])
            if i.get('status') not in active_statuses
            and str(i.get('inquiry_id') or '') not in live_deal_inq_ids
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
            if d.get('deal_id') in protected_deal_ids and d.get('inquiry_id')
        }
        term_indices = [
            idx for idx, i in enumerate(state['inquiries'])
            if i.get('status') not in active_statuses
            and str(i.get('inquiry_id') or '') not in kept_deal_inq_ids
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
        # 已无可淘汰的历史时，交给传输层无损封装，不能删除未结案的询价。
        if not progressed:
            break
        over_budget = _dump_len() > max_chars

    # 终态窗口和长度兜底都可能淘汰询价。失去结案记录的旧行情不能再被当成未承接的新档。
    retired_qids = terminal_qids - {
        qid for i in state['inquiries'] for qid in i.get('related_quote_ids') or []
    } - protected_qids_hard
    if retired_qids:
        state['quotes'] = [q for q in state['quotes'] if q['quote_id'] not in retired_qids]
    _reconcile_spot_refs()
    if for_wire and _dump_len() > max_chars:
        packed = pack_workflow_object(
            state, 'state', max_chars,
            keep_ids=protected_inq_ids | protected_qids_hard | protected_deal_ids,
            keep_sources={cur_k},
        )
        state.clear()
        state.update(json.loads(packed))
    return state


def process_spot_message(
    message: dict,
    state_input: str | dict | None = None,
    *,
    hints: dict | None = None,
    segment_sink: list | None = None,
) -> dict:
    """逐消息执行现券上下文解析与状态演进，返回包含最新 state 和结构化结果的完整字典。"""
    validate_spot_message(message)
    state = load_spot_state(state_input, message)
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
    norm_raw_orig = norm_spot_text(raw_text).strip()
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

    # 幂等去重：已处理过的 message_id 不重复变更状态
    if mid in state.get('seen_message_ids', []) or mid in (state.get('message_quote_links') or {}):
        if rep is not None:
            rep.finish_message()
        return _format_spot_output(
            state,
            message,
            processing_status='ok',
            intents=['DUPLICATE_IGNORED'],
            quote_results=[],
            amendment_results=[],
            deal_results=[],
            message_items=[],
            shorthands=[],
            issues=[],
            attr_level='NONE',
            attr_reason='重复消息幂等跳过',
            target_inquiry_ids=[],
            target_quote_ids=[],
        )

    # 引用：被引消息不在会话里且涉及的券全未知时，先把引文快照重放为前序消息；再归纳引用上下文
    state = _maybe_replay_reply_snapshot(state, message)
    reference = _build_reference_context(state, message)

    state['turn_seq'] = int(state.get('turn_seq', 0)) + 1
    _expire_stale_inquiries(state, message)
    state['seen_message_ids'].append(mid)
    state.setdefault('sources', {})[mid] = {
        'message_id': mid,
        'sender_id': message.get('sender_id'),
        'message_direction': message.get('message_direction'),
        'message_time': message.get('message_time'),
        'raw_text': raw_text,
    }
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
    deals, after_deals_text = parse_deal_tickets(
        norm_raw,
        message_direction=message.get('message_direction'),
        identity_profile=identity_profile,
    )
    pending_before = state.get('pending_deal_amend_id')
    if not deals or reference['has_reference']:
        state.pop('amendment_receipt_id', None)
    for d in deals:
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
        )
        if rep is not None and len(deal_results) > previous_count:
            rep.deal_lines.append({
                'deal_id': deal_results[-1]['deal_id'],
                'evidence_text': deal_results[-1].get('evidence_text') or '',
            })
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

    # 4. 提取结构化私域行情（单条或批量 2~33 条）
    if after_deals_text:
        after_deals_text = _split_multi_bond_lines(after_deals_text, state)
    q_seg_log: list[dict] | None = [] if rep is not None else None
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
    for mq, quote_key in zip(market_quotes, quote_keys):
        proposal = mq.pop('_directed_proposal', '')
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
            multi_lot=quote_key[0] != 'UNKNOWN' and quote_keys.count(quote_key) > 1,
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
    if isinstance(hints, dict) and hints.get('extra_quote_lines'):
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

    # S2 / FR-06.1：对手单券单行「价 量 出/还能要」是冲着我方的定向提议，建询价单
    if (
        same_msg_quote is not None
        and len(market_quotes) == 1
        and not deals
        and _is_counter_directed_single_quote(state, message, market_quotes[0], remaining_utterance)
    ):
        _open_counter_directed_inquiry(
            state,
            same_msg_quote,
            same_msg_anchor,
            message,
            message_items,
            intents,
            target_inquiry_ids,
            attribution_records,
        )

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

    if trade_offer and not reported_deal and (quote_results or target_inquiry_ids) and not issues:
        notices.append({'code': 'TRADE_PRICE_OFFER'})

    # F-A/F-B 双确认后的高风险新建询价（hints.new_inquiries）
    if (isinstance(hints, dict) and hints.get('new_inquiries') and not reported_deal and not sent_bonds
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

    if bond_mentions and set(intents) <= {'ACK', 'CHAT'} and not target_inquiry_ids and not deal_results:
        intents = ['BOND_INFO']
        state['sources'][mid]['bond_info_only'] = True
    elif not intents:
        intents.append('NEW_QUOTE' if market_quotes and quote_results and not target_inquiry_ids and not deal_results else 'CHAT')
    source = state['sources'][mid]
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

    if state['inquiries'] or state['quotes'] or state['deals']:
        state.setdefault('dialog_parties', {}).update(_dialog_parties(message))
    state['version'] += 1
    if issues:
        state.setdefault('issues', []).extend(issues)
    _seal_prior_deals(state, prior_deal_snaps, allow_withdraw='CANCEL' in intents)
    _refresh_deal_results(state, deal_results)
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

    return _format_spot_output(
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
    )


def is_market_quote_intent(intents, target_inquiry_ids, deal_results) -> bool:
    """只认本轮的行情意图，不把同时指向询价或成交的对话改成纯行情。"""
    if target_inquiry_ids or deal_results:
        return False
    actions = set(intents or ()) - {'ACK', 'CHAT'}
    return bool(actions) and actions <= {'NEW_QUOTE', 'COUNTER_QUOTE'}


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
) -> dict:
    now_h = _message_epoch_hours(message.get('message_time'))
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
    if intents != ['DUPLICATE_IGNORED']:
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
    market_only = quote_results and is_market_quote_intent(intents, target_inquiry_ids, deal_results)
    intents_cn = [
        '批量报价' if ((market_only and it in ('NEW_QUOTE', 'COUNTER_QUOTE'))
                   or (it == 'NEW_QUOTE' and len(quote_results) >= 2))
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
    )
    # 模型只能补缺失字段。对手发言不能改本方量、户名和清算，且只有明确复述本方价才可补它。
    # 唯一目标的券码和对手价量均已齐备、也无行权或复述信息时，不再请求一个必被丢弃的补充。
    complete_counter = False
    if (message.get('message_direction') == 'received' and len(target_inquiry_ids) == 1
            and not issues and not re.search(r'你|您|行权|到期', raw_for_fast)):
        selected = _inquiry_by_id(state, target_inquiry_ids[0])
        terms = (selected or {}).get('fields') or {}
        complete_counter = bool(terms.get('bond_code') and terms.get('counter_yield_pct') is not None
                                and terms.get('counter_volume_wan') is not None)
    patch_allowed = not (gated_only or bond_mentions or 'CANCEL' in intents or 'DEAL_REPORT' in intents or deal_results or confirmed_only or complete_counter
                         or {'MARKET_TRADE_REFERENCE', 'UNASSIGNED_ACCOUNT'}.intersection(gate_reasons or ()))
    needs_llm = patch_allowed and not (
        intents in (['NEW_QUOTE'], ['DUPLICATE_IGNORED'], ['IGNORE_NON_SPOT'])
        or is_trivial_chat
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
        'quote_count_in_message': len(quote_results),
        'amendment_count_in_message': len(amendment_results),
        'deal_count_in_message': len([d for d in deal_results if d.get('status') != 'withdrawn']),
        'withdrawn_count_in_message': len(all_withdrawn),
        'needs_llm_fallback': needs_llm,
        'llm_patch_allowed': patch_allowed,
        'gate_reasons': list(gate_reasons or []),
        'notices': list(notices or []),
    }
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
