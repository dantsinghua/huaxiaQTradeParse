"""现券上下文引擎：外部沙箱守卫、正则常量与纯词法辅助工具。"""
from __future__ import annotations

import copy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import math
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
    'BOND_YEAR_PAT',
    'BOND_YEAR_HEAD',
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
            BOND_YEAR_PAT,
            BOND_YEAR_HEAD,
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
    r'|(?<![0-9A-Za-z.])' + BOND_YEAR_HEAD + r'[\u4e00-\u9fff]{2,6}'
    r'(?=(?:\s*\(\s*\))?\s+(?:(?i:ofr|offer|bid)|卖出|买入|出|收|卖|买)\s*[:：]?\s*(?:行权|到期|净价|全价|收益率)?\s*\d)'
    r'|(?<![0-9A-Za-z.])' + BOND_YEAR_HEAD + r'(?![0-9])[\u4e00-\u9fffA-Za-z]{2,14}?'
    r'(?:(?:MTN|PPN|SCP|CP|CD|GN|TLAC非资本债|二级资本债|二级|永续债|永续|债)\d{0,4}[A-Z]{0,2}|[KYDFCGV]\d{1,3}|\d{2}[A-Z]?)'
    r'(?:\([^()\s]{1,8}\))?'
    r'|(?<![0-9A-Za-z.])' + BOND_YEAR_HEAD + r'[\u4e00-\u9fff]{2,6}(?=\s*[（(]\s*\d{6,9}(?:\.(?:SH|SZ|IB|BJ))?\s*[)）]|\s*[（(]?\s*$|(?:\s*\(\s*\))?\s+\d)'
    # 「年份 + 发行人简称 + 1~2 位期次」的短简称，如 "23国开1"、"24农发3"（期次后不得紧跟数字/小数点）
    r'|(?<![0-9A-Za-z.])' + BOND_YEAR_HEAD + r'[\u4e00-\u9fff]{2,6}\d{1,2}[A-Z]?(?![0-9A-Za-z.%])'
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


# 明确改清算（「清算改为明天+0」「清算更正为12.20+0」「改清算明天+0」）：只改清算，不改对手；不吞逗号/分号后续字段
_SETTLE_AMEND_RE = re.compile(
    r'^(?:把)?(?:清算|交割)(?:速度|日期|时间)?\s*(?:改|更正|更改|换)(?:为|成|到)?\s*([^\s,，;；]+)$'
    r'|^(?:改|更正|更改)(?:清算|交割)(?:速度|日期|时间)?(?:为|成|到)?\s*([^\s,，;；]+)$'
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


def _bond_identity_conflict(name_a: str | None, name_b: str | None) -> bool:
    return bond_name_conflict(name_a, name_b)


def _norm_compare_text(text: str | None) -> str:
    return re.sub(r'\s+', '', norm_spot_text(text or ''))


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


_SPOT_IDLE_HOURS = 18.0


_BOND_IDENTITY_CHANGE = re.compile(
    r'^(?:这笔|该笔|刚才的?|请|把|将|\s)*(?:(?:债券|券名|简称|券码|债券代码|标的)\s*'
    r'(?:更正|修改|改|换|补充|补齐|应)(?:为|成|到|是)?|(?:更正|修改|改|换|补充|补齐|补)'
    r'(?:债券代码|券名|简称|券码|债券|标的)(?:为|成|到|是)?)\s*[:：]?\s*'
)


_PREVIOUS_TRADE_RE = re.compile(r'上一笔|上一单|上一张|最后一笔')


_PREVIOUS_TERMS = re.compile(
    r'^(?:请|麻烦|帮我|把|将|\s)*(?:' + _PREVIOUS_TRADE_RE.pattern + r')(?:成交单?)?(?:的)?[\s，,:：]*'
)


_TRADE_PRICE_MOVE = re.compile(
    r'(?:上调|下调|调高|调低|抬|涨|跌|降|加|减|提高|降低|往上|往下|上浮|下浮)'
    r'[^，,；;\n]{0,9}(?:价|收益率|%|bp)|(?:价|收益率)[^，,；;\n]{0,5}(?:上调|下调|涨|跌|降|加|减)', re.I,
)


_STANDALONE_CORRECTION_HEADER_RE = re.compile(
    r'^[\s，,:：]*[【\[]?(?:刚才(?:那|这)?(?:几)?笔|这(?:几)?笔|上(?:一|几)?笔)?'
    r'(?:更正|订正|修正|纠正|改一下|改成交|修改成交)[】\]]?[\s，,:：]*$'
)


_AGREEMENT_CLAUSE_RE = re.compile(
    r'[（(【\[]\s*约定(?:编号|号)[ \t]*[:：]?[ \t]*(?:[【\[(（][ \t]*[A-Za-z0-9][A-Za-z0-9_-]*[ \t]*[】\])）]|[A-Za-z0-9][A-Za-z0-9_-]*)\s*[）)】\]]'
    r'|约定(?:编号|号)[ \t]*[:：]?[ \t]*(?:[【\[(（][ \t]*[A-Za-z0-9][A-Za-z0-9_-]*[ \t]*[】\])）]|[A-Za-z0-9][A-Za-z0-9_-]*)',
)


_EXPLICIT_VOL_UNIT_RE = re.compile(r'(?:kw?|ed?|w|千万|亿元?|万元?)\s*$', re.I)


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


_LOT_POSITION = re.compile(r'第\s*(\d+|[一二两三四五六七八九十]{1,3})\s*(笔|档)')


_INDEPENDENT_OFFER = re.compile(
    r'(?:^(?:同券|这只|这笔|同一只)?|[，,。 ])(?:另问|另报|另起一笔|再报一笔|另算一笔)'
    r'|(?<![不别没])(?:再出|再要|继续出|继续要)(?=\s*(?:\d|(?:bid|ofr|offer)\b))',re.I)


_OFFER_PRICE_KEYS = ('yield_pct', 'net_price', 'full_price')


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


# 我方成交用语的方向语义（与对手侧 tkn/gvn/给我/给你 对称）：卖出=给你/出给你/卖给你/gvn；买入=给我/要/点/拿/收/tkn。
OUR_SELL_DEAL_WORD_RE = re.compile(r'给你|卖给你|(?<![A-Za-z])(?:gvn|given)(?![A-Za-z])', re.I)


OUR_BUY_DEAL_WORD_RE = re.compile(
    r'给我|给偶|(?<![需重主只想将紧概纲])要(?!求|是|点|不)|拿(?!不)|(?<![请审])收(?!到|益|盘|藏|货|不)|(?<![一重快差半有])点(?!位|心|数|评|不)|(?<![A-Za-z])(?:tkn|taken)(?![A-Za-z])',
    re.I,
)


# 「请对方考虑上一条提议」的话（你看看/你看下/看下呢/你考虑下/您看看…）：找最近上文时透明。「我看看/我问问」不算。
ACK_CTX_CONSIDER_RE = re.compile(
    r'^(?:你|您|你们)?(?:再)?(?:看看|看下|看一下|瞧瞧|矅矅|考虑下|考虑一下|考虑考虑|斟酌下|斟酌一下)(?:呢|吧|哈|啊|呀|哈)?$'
)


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


_EDIT_ORDINAL = re.compile(r'第([一二三四五六七八九十两]|\d{1,2})(?:笔|条|单|只|张)')


_QUOTED_TAKE = re.compile(
    rf'^\s*(?:(\d{{2,4}}|\d{{1,2}}\.\d+%?)\s*)?(?:我方|我)?\s*'
    rf'(点|收|要|拿|给我|给你|tkn|gvn)(?:了|一下)?\s*({_SPOT_SIZE_EXPR})[!！。~～\s]*$', re.I)


_LOT_ACTION_RE = re.compile(
    r'改|更正|调整|换成|撤|取消|作废|不给|给你|给我|你\s*(?:bid|ofr)|成交|拍板|不要|不出|不收'
    r'|(?<![a-z])(?:ref|done|tkn|gvn)(?![a-z])', re.I,
)


_RELAYED_SIZE = re.compile(r'^(?:他(?:们)?|客户|对方)(?:那边|这边|手上)?(?=(?:目前|就|仅|只|还|最多))')


_TAKE_WITH_SIZE = re.compile(
    rf'^(?:那|好的?[,， ]*)?(?:我(?:们)?)?(?:可以)?(?:点|给我|要|收|拿)(?:个)?\s*(?P<amount>{_REF_SIZE})?'
    r'(?:了|吧|哈|一下|下|可以)?$',
    re.I,
)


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


_CP_ENTITY_SUBSIDIARY_TAGS = (
    '理财', '资管', '资产管理', '基金', '信托', '租赁', '金租', '保险', '人寿', '财险', '期货', '消费金融', '消金',
)


_GENERIC_CP_TYPE_WORDS = frozenset({'银行', '证券', '基金', '信托', '理财', '保险', '期货', '资管'})


_TICKET_INST_EXTRACT_RE = re.compile(
    r'^(.+?(?:证券资产管理|证券资管|银行理财|银行资产管理|银行资管|基金资产管理|基金管理|基金资管|'
    r'保险资产管理|保险资管|信托资产管理|期货资产管理|期货资管|理财有限责任公司|资产管理|金融租赁|财务公司|'
    r'理财|银行|证券|信托|基金|保险|资管|期货)(?:股份有限公司|有限责任公司|有限公司)?)'
)


_COUNTER_DIRECTED_TAIL_DECOR_RE = re.compile(r'^[\s~～!！。.,，]*$')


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
