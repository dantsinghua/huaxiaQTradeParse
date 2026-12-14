"""现券解析（bond_parser）森浦 Quebee 规范字段正则与关键字提取器（纯标准库）。

严格对照《14-森浦Quebee三接口适配.md》实现：
1. 星标识别（bargainFlag）：'0' 无星，'1' 单星 '*'，'2' 双星 '**'（双边盘口按买盘/卖盘各自独立提取）。
2. P 标记识别（quoteDividedFlag）：'Y' 含 P 拆分标记，'N' 无（双边盘口按买盘/卖盘各自独立提取）。
3. OCO / 打包识别（ocoFlag）：'0' 无，'1' OCO，'2' 打包。
4. 暗盘识别（privateQuote）：'Y' 暗盘，'N' 明盘（默认 'N'）。
5. 行权识别（yieldType）：priceType='3' 时必有，默认 'MATURITY'；仅当该券所在正文（剔除估值模板“行权/到期”说明与“行权日”后）出现“行权”二字时填 'EXERCISE'。
6. 价格类型（priceType）：'1' 净价，'2' 全价，'3' 收益率，'4' 利差。
7. 我方方向码值（side）：'1' bid，'2' ofr，'3' tkn（我方买+点价/taken/我要），'4' gvn（我方卖+给价/given/给你）。只表示我方方向。
8. 六家经纪商识别（onBehalfOfCompID）：'1' TPSC 国利，'2' CNEX 国际，'3' CCTB 中诚，'4' PTCN 平安，'5' CTTJ 信唐，'6' UEDA 上田；未出现时不猜，留空 ""。
9. 券种识别（securityType）：'1' 信用债，'2' 利率债，'3' NCD；无法明确归入时不猜，留空 ""。
10. 清算速度与交割日（settlType / settlDate / tradeDate / clearSpeed）。
11. 附加交易条件（exchange / whole / continuation / refund / refundNum / market）：'-1' 仅表示显式取消，未提及时留空 ""。
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import re
from typing import Any

from huaxia.spot_bond_parser import (
    BOND_CODE_FULL_RE,
    RATING_TOKEN_RE,
    SETTLEMENT_DATE_TOKEN_RE,
    SETTLEMENT_TOKEN_RE,
    TENOR_TOKEN_RE,
    norm_spot_text,
    resolve_delivery_date,
    split_code_market,
)

_CN_TZ = timezone(timedelta(hours=8))

_STAR_NORMALIZE_MAP = str.maketrans({'＊': '*', '★': '*', '☆': '*'})

# 估值模板与日期说明遮罩：避免行情模板中的 "中债估值:2.15/2.30(行权/到期)" 或 "行权日:2027-05-01" 误触发 EXERCISE
_VALUATION_EXERCISE_LABEL_RE = re.compile(
    r'(?:(?:昨日)?中债(?:估值)?|中证(?:估值)?|估值)\s*(?:\([^()]{1,12}\))?\s*[:：]?\s*'
    r'\d+(?:\.\d+)?(?:\s*[|/]\s*\d+(?:\.\d+)?)?\s*权?\s*(?:行权\s*[/|]\s*到期|到期\s*[/|]\s*行权|\(\s*行\s*/\s*到\s*\)|\(\s*行权\s*[/|]\s*到期\s*\))?'
    r'|行权日\s*[:：]?\s*(?:\d{4}[-/.年]\d{1,2}[-/.月]\d{1,2}日?)?'
    r'|\(\s*行\s*/\s*到\s*\)|行权\s*/\s*到期|到期\s*/\s*行权',
    re.I,
)

# P 标记识别：紧贴数量/价格、括号内 (P)/(P,行权) 或盘口区独立 P 标记（严格排除 SCP/PPN/CP/BP/PTCN/TPSC 等英文词）
_DIVIDED_P_ATTACHED_RE = re.compile(
    r'(?<![A-Za-z])(?:\d+(?:\.\d+)?(?:\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万))?\*{0,3})\s*[Pp](?![A-Za-z0-9])'
    r'|[（(][^（）()]{0,14}(?<![A-Za-z])[Pp](?![A-Za-z0-9])[^（）()]{0,14}[)）]'
    r'|(?:^|[\s/*,，])[Pp](?:\*{1,2})?(?=[\s/*,，。]|$)',
)

_OCO_CANCEL_RE = re.compile(r'(?:取消|不|非|无)\s*(?:OCO|二选一|打包)', re.I)
_PACK_RE = re.compile(r'(?<!不)(?<!非)(?<!取消)打包')
_OCO_RE = re.compile(r'(?<![A-Za-z])OCO(?![A-Za-z])|(?<!不)(?<!非)(?<!取消)二选一', re.I)

_PRIVATE_NEG_RE = re.compile(r'(?:非|不是|不发|取消)\s*暗盘')

_TKN_EXPLICIT_RE = re.compile(r'(?<![A-Za-z])(?:tkn|taken|tk)(?![A-Za-z])|点价|我点|点了', re.I)
_GVN_EXPLICIT_RE = re.compile(r'(?<![A-Za-z])(?:gvn|given|gv)(?![A-Za-z])|给价', re.I)
_SENT_TAKE_PHRASE_RE = re.compile(r'我要(?:了|这只|这个)?(?=$|[\s,，。!！~～0-9])|这(?:只|个|笔)?要了|收了')
_SENT_GIVE_PHRASE_RE = re.compile(r'(?:出)?给你[吧了呀~～!]*(?=$|[\s,，。!！~～0-9])')

_NET_PRICE_RE = re.compile(
    r'净价\s*[:：]?\s*(\d{2,3}(?:\.\d+)?)|(\d{2,3}\.\d+)\s*净价',
)
_FULL_PRICE_RE = re.compile(
    r'全价\s*[:：]?\s*(\d{2,3}(?:\.\d+)?)|(\d{2,3}\.\d+)\s*全价',
)
_SPREAD_PRICE_RE = re.compile(
    r'利差\s*[:：]?\s*([+\-]?\d+(?:\.\d+)?)\s*(?:bp|BP|%)?|([+\-]?\d+(?:\.\d+)?)\s*(?:bp|BP)?\s*利差',
)

# 六家经纪商精确识别（排除非经纪商金融机构如平安银行/平安证券/中诚信托/华能国际/海岳国际信托）
_NON_BROKER_NOISE_RE = re.compile(
    r'平安(?:银行|证券|理财|资管|资产|信托|基金|保险|人寿|财险|产险|租赁|普惠|养老)'
    r'|中诚(?:信托|国际|基金|证券|资本)'
    r'|(?:海岳|华能|中芯|中银|建银|工银|交银|招银|兴银|信银|中信|华泰|国泰|海通|广发|东方|光大)国际[\u4e00-\u9fff]*'
    r'|国际(?:信托|电力|集团|控股|实业|租赁|银行|证券|大厦|机场|港务|物流)',
)

_BROKER_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ('1', re.compile(r'国利|(?<![A-Za-z])TPSC(?![A-Za-z])|(?<![A-Za-z])tullett(?![A-Za-z])', re.I)),
    ('2', re.compile(r'【\s*国际\s*】|上海国际货币|国际货币|国际(?:信用债?|利率债?|存单|资金|经纪)|(?<![A-Za-z])CNEX(?![A-Za-z])', re.I)),
    ('3', re.compile(r'【\s*中诚\s*】|中诚宝捷思|中诚(?:货币|信用债?|利率债?|存单|经纪)|(?<![A-Za-z])CCTB(?![A-Za-z])', re.I)),
    ('4', re.compile(r'【\s*平安\s*】|平安利顺|利顺|平安(?:货币|信用债?|利率债?|存单|经纪)|(?<![A-Za-z])PTCN(?![A-Za-z])', re.I)),
    ('5', re.compile(r'信唐|(?<![A-Za-z])CTTJ(?![A-Za-z])', re.I)),
    ('6', re.compile(r'上田(?:八木)?|(?<![A-Za-z])UEDA(?![A-Za-z])', re.I)),
)


def format_quebee_number(val: Any) -> str:
    """将价格或数量格式化为干净字符串（不丢有效小数位，整数去 `.0`，空或 0 量由调用方控制）。"""
    if val is None or isinstance(val, bool):
        return ''
    s = str(val).strip()
    if not s:
        return ''
    try:
        d = Decimal(s)
    except (InvalidOperation, ValueError):
        return s
    norm = d.normalize()
    text = format(norm, 'f')
    return text


def format_quebee_size(val: Any) -> str:
    """Quebee 报量字段格式化：无量或 <=0 时严格返回空串 ""，绝不返回 "0"。"""
    if val is None or isinstance(val, bool):
        return ''
    try:
        d = Decimal(str(val).strip())
    except (InvalidOperation, ValueError):
        return ''
    if d <= 0:
        return ''
    norm = d.normalize()
    return format(norm, 'f')


def parse_message_datetime(message_time: str | int | float | None) -> datetime:
    """解析消息时间为带时区 datetime（默认东八区），供毫秒时间戳、tradeDate 与 transactTime 统一使用。"""
    if isinstance(message_time, (int, float)) and not isinstance(message_time, bool):
        ts = float(message_time)
        if ts > 1e11:
            ts /= 1000.0
        return datetime.fromtimestamp(ts, tz=_CN_TZ)
    raw = str(message_time or '').strip()
    if raw:
        if raw.isdigit():
            ts = float(raw)
            if ts > 1e11:
                ts /= 1000.0
            return datetime.fromtimestamp(ts, tz=_CN_TZ)
        iso = raw.replace('Z', '+00:00')
        try:
            dt = datetime.fromisoformat(iso)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=_CN_TZ)
            return dt.astimezone(_CN_TZ)
        except ValueError:
            for fmt in ('%Y-%m-%d %H:%M:%S.%f', '%Y-%m-%d %H:%M:%S', '%Y/%m/%d %H:%M:%S', '%Y-%m-%d'):
                try:
                    return datetime.strptime(raw, fmt).replace(tzinfo=_CN_TZ)
                except ValueError:
                    continue
    return datetime.now(_CN_TZ)


def format_epoch_ms(message_time: str | int | float | None) -> int:
    dt = parse_message_datetime(message_time)
    return int(round(dt.timestamp() * 1000))


def format_trade_date_yyyymmdd(message_time: str | int | float | None) -> str:
    return parse_message_datetime(message_time).strftime('%Y%m%d')


def format_transact_time_ms(message_time: str | int | float | None) -> str:
    dt = parse_message_datetime(message_time)
    ms = int(round(dt.microsecond / 1000.0))
    if ms >= 1000:
        dt = dt + timedelta(seconds=1)
        ms = 0
    return f"{dt.strftime('%Y-%m-%d %H:%M:%S')}.{ms:03d}"


def extract_bargain_flag(fragment: str | None) -> str:
    """识别单边文本中的星号等级：无星 -> '0'，单星 '*' -> '1'，双星及以上 '**' -> '2'。"""
    if not fragment:
        return '0'
    s = str(fragment).translate(_STAR_NORMALIZE_MAP)
    # 剔除行首全局标题如 "请示ofr*~" 避免污染无星单券
    s = re.sub(r'^\s*(?:今日(?:二级)?\s*)?请示\s*(?:ofr|offer|bid)\s*\*+~?\s*', '', s, flags=re.I)
    runs = [len(m.group(0)) for m in re.finditer(r'\*+', s)]
    if not runs:
        return '0'
    best = max(runs)
    if best >= 2:
        return '2'
    return '1'


def _clean_zone_for_p_flag(fragment: str) -> str:
    s = norm_spot_text(fragment)
    s = BOND_CODE_FULL_RE.sub(' ', s)
    s = TENOR_TOKEN_RE.sub(' ', s)
    s = RATING_TOKEN_RE.sub(' ', s)
    s = re.sub(
        r'(?:SCP|PPN|MTN|CP|CD|GN|NPB|BC|BP|bp|TPSC|CNEX|CCTB|PTCN|CTTJ|UEDA|OCO|VIP)\d*[A-Za-z0-9]*',
        ' ',
        s,
        flags=re.I,
    )
    # 遮罩 2 位年份开头的债券简称（前置 (?<![0-9.]) 防止误伤 2000万P / 3000wP 等报量）
    s = re.sub(r'(?<![0-9.])[0-9]{2}[\u4e00-\u9fff]{1,18}[0-9A-Za-z]{0,8}', ' ', s)
    return s


def extract_quote_divided_flag(fragment: str | None) -> str:
    """识别单边文本中的 P 拆分标记：有 P -> 'Y'，无 -> 'N'。"""
    if not fragment:
        return 'N'
    cleaned = _clean_zone_for_p_flag(str(fragment))
    return 'Y' if _DIVIDED_P_ATTACHED_RE.search(cleaned) else 'N'


def extract_bilateral_side_flags(
    segment_text: str | None,
    *,
    quote_side: str | None = None,
) -> dict[str, str]:
    """针对格式化行情单券片段，分别提取买盘(bid)与卖盘(ofr)各自的星标(bargainFlag)与P标记(quoteDividedFlag)。"""
    raw = str(segment_text or '').translate(_STAR_NORMALIZE_MAP)
    if not raw.strip():
        return {
            'bargain_flag': '0',
            'bid_bargain_flag': '0',
            'ofr_bargain_flag': '0',
            'quote_divided_flag': 'N',
            'bid_quote_divided_flag': 'N',
            'ofr_quote_divided_flag': 'N',
        }

    # 先遮罩估值模板（如 "中债估值: 2.15/2.30 行权/到期"）、评级（如 "AAA/AAA"）、交割日与券码简称，防止其中的 '/' 干扰盘口左右切分
    work = norm_spot_text(raw).translate(_STAR_NORMALIZE_MAP)
    work = _VALUATION_EXERCISE_LABEL_RE.sub(' ', work)
    work = RATING_TOKEN_RE.sub(' ', work)
    work = SETTLEMENT_DATE_TOKEN_RE.sub(' ', work)
    work = BOND_CODE_FULL_RE.sub(' ', work)
    work = TENOR_TOKEN_RE.sub(' ', work)
    work = re.sub(r'(?<![0-9.])[0-9]{2}[\u4e00-\u9fff]{1,18}[0-9A-Za-z]{0,10}(?:\([^()\s*Pp]{1,8}\)){0,2}', ' ', work)

    if '/' in work:
        # 收集所有 `left / right` 对（含交错式 `1.87* 2000P / 1.85** 3000` 或分离式 `1.87*/1.85**  2000P/3000`）
        left_chunks: list[str] = []
        right_chunks: list[str] = []
        # 一条分隔线时，星号可能在价格与数量之间的括注中，不能只取紧挨斜杠的数字。
        if work.count('/') == 1:
            left, right = work.split('/')
            left_chunks.append(left)
            right_chunks.append(right)
        else:
            for pm in re.finditer(r'([^\s/]+(?:\([^()]{0,16}\))?)\s*/\s*([^\s/]+(?:\([^()]{0,16}\))?)', work):
                left_chunks.append(pm.group(1))
                right_chunks.append(pm.group(2))

        if left_chunks or right_chunks:
            left_joined = ' '.join(left_chunks)
            right_joined = ' '.join(right_chunks)
            bid_bf = extract_bargain_flag(left_joined)
            ofr_bf = extract_bargain_flag(right_joined)
            bid_pf = extract_quote_divided_flag(left_joined)
            ofr_pf = extract_quote_divided_flag(right_joined)
            overall_bf = str(max(int(bid_bf), int(ofr_bf)))
            overall_pf = 'Y' if (bid_pf == 'Y' or ofr_pf == 'Y') else 'N'
            return {
                'bargain_flag': overall_bf,
                'bid_bargain_flag': bid_bf,
                'ofr_bargain_flag': ofr_bf,
                'quote_divided_flag': overall_pf,
                'bid_quote_divided_flag': bid_pf,
                'ofr_quote_divided_flag': ofr_pf,
            }

    single_bf = extract_bargain_flag(work)
    single_pf = extract_quote_divided_flag(work)
    side_norm = str(quote_side or '').strip().lower()
    return {
        'bargain_flag': single_bf,
        'bid_bargain_flag': single_bf if side_norm in ('bid', 'bilateral', '') else '0',
        'ofr_bargain_flag': single_bf if side_norm in ('ofr', 'offer', 'bilateral', '') else '0',
        'quote_divided_flag': single_pf,
        'bid_quote_divided_flag': single_pf if side_norm in ('bid', 'bilateral', '') else 'N',
        'ofr_quote_divided_flag': single_pf if side_norm in ('ofr', 'offer', 'bilateral', '') else 'N',
    }


def extract_oco_flag(text: str | None) -> str:
    """识别 OCO 与打包标记：'0' 无，'1' OCO，'2' 打包。"""
    if not text:
        return '0'
    s = norm_spot_text(text)
    s_clean = _OCO_CANCEL_RE.sub(' ', s)
    if _PACK_RE.search(s_clean):
        return '2'
    if _OCO_RE.search(s_clean):
        return '1'
    return '0'


def extract_private_quote_flag(text: str | None) -> str:
    """识别暗盘标记：原文出现“暗盘”（且非“非暗盘/取消暗盘”）填 'Y'，否则 'N'。"""
    if not text:
        return 'N'
    s = norm_spot_text(text)
    s_clean = _PRIVATE_NEG_RE.sub(' ', s)
    return 'Y' if '暗盘' in s_clean else 'N'


def extract_yield_type(text: str | None, *, price_type: str = '3') -> str:
    """严格遵循森浦 Quebee 行权识别规范：
    - priceType='3' 时 yieldType 必有，默认 'MATURITY'；
    - 只有该券所在消息正文（剔除估值模板中的“行权/到期”说明及“行权日”字段后）出现“行权”二字（且非“非行权”），才填 'EXERCISE'；
    - 没有“行权”二字时，即使行情模板含行权估值，仍填 'MATURITY'。
    """
    s = norm_spot_text(text or '')
    cleaned = _VALUATION_EXERCISE_LABEL_RE.sub(' ', s)
    cleaned = re.sub(r'非行权', ' ', cleaned)
    has_exercise = ('行权' in cleaned)
    if has_exercise:
        return 'EXERCISE'
    if str(price_type) == '3':
        return 'MATURITY'
    if '到期' in cleaned:
        return 'MATURITY'
    return ''


def extract_price_type_and_value(
    raw_text: str | None,
    *,
    yield_pct: float | int | None = None,
    net_price: float | int | None = None,
    full_price: float | int | None = None,
    spread_val: float | int | None = None,
    price_form: str | None = None,
) -> tuple[str, str, str]:
    """提取 Quebee (priceType, price, yield_str)：
    '1' 净价，'2' 全价，'3' 收益率（默认主路径），'4' 利差。
    """
    s = norm_spot_text(raw_text or '')
    pf = str(price_form or '').strip()

    # 1. 原文显式利差
    sp_m = _SPREAD_PRICE_RE.search(s)
    if pf == '利差' or spread_val is not None or sp_m:
        val = spread_val if spread_val is not None else (sp_m.group(1) or sp_m.group(2) if sp_m else None)
        p_str = format_quebee_number(val) if val is not None else ''
        y_str = format_quebee_number(yield_pct) if yield_pct is not None else ''
        return '4', p_str, y_str

    # 2. 原文显式全价
    fp_m = _FULL_PRICE_RE.search(s)
    if pf in ('全价', 'FULL_PRICE') or full_price is not None or (fp_m and yield_pct is None):
        val = full_price if full_price is not None else (fp_m.group(1) or fp_m.group(2) if fp_m else None)
        if val is not None:
            p_str = format_quebee_number(val)
            y_str = format_quebee_number(yield_pct) if yield_pct is not None else ''
            return '2', p_str, y_str
    if fp_m and '全价' in s and yield_pct is None:
        return '2', format_quebee_number(fp_m.group(1) or fp_m.group(2)), ''

    # 3. 净价（当主报价为净价，或无收益率但识别出净价，或原文仅报净价）
    np_m = _NET_PRICE_RE.search(s)
    if pf in ('净价', 'NET_PRICE') or (net_price is not None and yield_pct is None):
        val = net_price if net_price is not None else (np_m.group(1) or np_m.group(2) if np_m else None)
        p_str = format_quebee_number(val) if val is not None else ''
        y_str = format_quebee_number(yield_pct) if yield_pct is not None else ''
        return '1', p_str, y_str
    if np_m and yield_pct is None:
        return '1', format_quebee_number(np_m.group(1) or np_m.group(2)), ''

    # 4. 收益率主路径
    if yield_pct is not None:
        p_str = format_quebee_number(yield_pct)
        return '3', p_str, p_str

    # 若原文显式写了全价/净价同时无 yield_pct
    if fp_m:
        return '2', format_quebee_number(fp_m.group(1) or fp_m.group(2)), ''
    if np_m:
        return '1', format_quebee_number(np_m.group(1) or np_m.group(2)), ''

    return '3', '', ''


def extract_quebee_side(
    our_direction: str | None,
    raw_text: str | None,
    *,
    intents: list[str] | tuple[str, ...] = (),
    message_direction: str = 'sent',
    is_market_quote: bool = False,
    is_deal: bool = False,
) -> str:
    """将已归一到我方的方向（bid/ofr）映射为森浦 Quebee `side` 码值：
    - '1': bid（我方在买）
    - '2': ofr（我方在卖）
    - '3': tkn（我方方向仍是买，且本句为点价 / taken / 我方拍板我要）
    - '4': gvn（我方方向仍是卖，且本句为给价 / given / 我方拍板给你）
    若我方尚无方向，返回空串 ""（严禁用对手盘口方向冒充我方方向）。
    """
    od = str(our_direction or '').strip().lower()
    if od not in ('bid', 'ofr'):
        return ''
    s = norm_spot_text(raw_text or '')
    intent_set = set(intents or ())
    is_sent = (str(message_direction or '').strip().lower() == 'sent')

    if is_market_quote:
        return '1' if od == 'bid' else '2'

    if od == 'bid':
        if _TKN_EXPLICIT_RE.search(s):
            return '3'
        if not is_deal and is_sent:
            if 'MATCH_CONFIRM' in intent_set and (_SENT_TAKE_PHRASE_RE.search(s) or '我要' in s):
                return '3'
            if _SENT_TAKE_PHRASE_RE.search(s) and not re.search(r'(?<![A-Za-z])bid(?![A-Za-z])|收券', s, re.I):
                return '3'
        return '1'

    # od == 'ofr'
    if _GVN_EXPLICIT_RE.search(s):
        return '4'
    if not is_deal and is_sent:
        if 'MATCH_CONFIRM' in intent_set and (_SENT_GIVE_PHRASE_RE.search(s) or '给你' in s):
            return '4'
    return '2'


def extract_broker_comp_id(
    raw_text: str | None,
    *,
    counterparty_name: str | None = None,
    sender_name: str | None = None,
    broker_raw: str | None = None,
) -> str:
    """识别六家货币经纪商码值：
    '1' TPSC 国利，'2' CNEX 国际，'3' CCTB 中诚，'4' PTCN 平安，'5' CTTJ 信唐，'6' UEDA 上田。
    未明确出现时不猜测，返回 ""。
    """
    candidates = [
        f'【{broker_raw}】' if broker_raw else '',
        str(raw_text or ''),
        str(counterparty_name or ''),
        str(sender_name or ''),
    ]
    for src in candidates:
        if not src.strip():
            continue
        cleaned = _NON_BROKER_NOISE_RE.sub(' ', norm_spot_text(src))
        for code, pat in _BROKER_PATTERNS:
            if pat.search(cleaned):
                return code
    return ''


def extract_security_type(
    bond_code: str | None,
    bond_name: str | None,
    *,
    raw_text: str | None = None,
    counterparty_name: str | None = None,
) -> str:
    """识别森浦三类券种码值：'1' 信用债，'2' 利率债，'3' NCD。不能明确落入时返回 ""（绝不乱猜）。"""
    bname = str(bond_name or '').strip()
    bcode_raw = str(bond_code or '').strip()
    clean_code, mkt = split_code_market(bcode_raw) if bcode_raw else ('', None)
    ctx = f"{bname} {raw_text or ''} {counterparty_name or ''}"

    # 3: 同业存单 (NCD)
    if (
        re.search(r'(?<![A-Za-z])(?:NCD|CD\d{2,4})(?![A-Za-z])|同业存单', bname, re.I)
        or (len(clean_code) == 9 and clean_code.startswith('11'))
        or ('同业存单' in ctx and not bname)
    ):
        return '3'

    # 2: 利率债（国债、国开、口行/进出、农发、地方政府债）
    if re.search(r'国债|国开|农发|进出|口行|政金债|央行票据|央票|地方债', bname):
        return '2'
    if mkt == 'IB' and len(clean_code) == 6 and clean_code.startswith(('0002', '0003', '2202', '2302', '2402', '2502', '2602', '2400', '2500', '2600', '092', '1902', '2002', '2102')):
        return '2'
    if '利率债' in (counterparty_name or '') and not re.search(r'MTN|SCP|CP|PPN|公司|企业|永续|二级|转债', bname, re.I):
        return '2'

    # 1: 信用债（中票/短融/超短融/定向/公司债/企业债/可转债/商业银行二永债/ABS优先级）
    if re.search(
        r'(?<![A-Za-z])(?:MTN|SCP|CP|PPN|GN|ABN|ABS|PRN)(?![A-Za-z])'
        r'|永续债|二级资本债|二级债|资本债|转债|公司债|企业债|科创债|优[A-Z0-9]*$',
        bname,
        re.I,
    ):
        return '1'
    if mkt in ('SH', 'SZ') and len(clean_code) == 6 and clean_code.startswith(('11', '12', '13', '14', '15', '17', '18', '24', '25', '26', '28', '52')):
        return '1'
    if mkt == 'IB' and (
        clean_code.startswith(('102', '012', '042', '032', '082', '232', '242'))
    ):
        return '1'
    if '信用债' in (counterparty_name or ''):
        return '1'

    return ''


def extract_settlement_quebee(
    settlement_raw: str | None,
    raw_text: str | None = '',
    message_time: str | int | float | None = None,
) -> dict[str, str]:
    """解析森浦 Quebee 清算速度与交割日期字段：
    - tradeDate: yyyyMMdd
    - settlType: '1' T+0，'2' T+1，'3' 明天+0，'4' 不限（T+1/明天+0），或留空 ""
    - settlDate: yyyyMMdd（可算出时填，否则 ""）
    - clearSpeed: 原文清算速度描述（用于批量行情 clearSpeed）
    """
    dt = parse_message_datetime(message_time)
    trade_date_str = dt.strftime('%Y%m%d')
    s_norm = norm_spot_text(raw_text or '')

    token = str(settlement_raw or '').strip()
    if not token:
        if re.search(r'T\s*\+\s*1\s*[/或]\s*明天\s*\+\s*0|明天\s*\+\s*0\s*[/或]\s*T\s*\+\s*1|清算速度不限|交割不限', s_norm, re.I):
            return {'trade_date': trade_date_str, 'settl_type': '4', 'settl_date': '', 'clear_speed': '不限'}
        m_dt = SETTLEMENT_DATE_TOKEN_RE.search(s_norm)
        if m_dt:
            token = re.sub(r'\s+', '', m_dt.group(0))
        else:
            m_st = SETTLEMENT_TOKEN_RE.search(s_norm)
            if m_st:
                token = re.sub(r'\s+', '', m_st.group(0))

    if not token:
        return {'trade_date': trade_date_str, 'settl_type': '', 'settl_date': '', 'clear_speed': ''}

    tok_clean = re.sub(r'\s+', '', token).upper()
    if re.search(r'不限|T\+1/明天\+0|明天\+0/T\+1', tok_clean):
        return {'trade_date': trade_date_str, 'settl_type': '4', 'settl_date': '', 'clear_speed': tok_clean}

    settl_type = ''
    settl_date = ''

    if tok_clean in ('+0', 'T+0', '今天+0'):
        settl_type = '1'
        settl_date = trade_date_str
    elif tok_clean in ('+1', 'T+1', '今天+1'):
        settl_type = '2'
        settl_date = (dt.date() + timedelta(days=1)).strftime('%Y%m%d')
    elif tok_clean == '明天+0':
        settl_type = '3'
        settl_date = (dt.date() + timedelta(days=1)).strftime('%Y%m%d')
    elif tok_clean.startswith('明天+'):
        m_off = re.match(r'^明天\+(\d+)$', tok_clean)
        off = int(m_off.group(1)) if m_off else 0
        settl_type = '3' if off == 0 else tok_clean
        settl_date = (dt.date() + timedelta(days=1 + off)).strftime('%Y%m%d')
    else:
        # 显式月.日+N 或 月日+N（如 11.13+0 -> settlDate="20251113", settlType=""，与文档图 3 示例严格对齐）
        md_m = re.match(r'^(?:(\d{1,2})\.(\d{1,2})|(\d{1,2})月(\d{1,2})日)(?:\+(\d+)|交易所)?$', tok_clean)
        if md_m:
            mm = int(md_m.group(1) or md_m.group(3))
            dd = int(md_m.group(2) or md_m.group(4))
            plus_n = int(md_m.group(5) or '0')
            year = dt.year
            try:
                base_d = date(year, mm, dd)
                if (base_d - dt.date()).days < -300:
                    base_d = date(year + 1, mm, dd)
                target_d = base_d + timedelta(days=plus_n)
                settl_date = target_d.strftime('%Y%m%d')
            except ValueError:
                settl_date = ''
            # 远期 MM.DD+N（当目标交割日明显晚于 T+1 且非当期 +0/+1 成交回执时保留 MM.DD+N，否则按图 3 置空）
            settl_type = f'{mm:02d}.{dd:02d}+{plus_n}' if plus_n >= 2 else ''
        else:
            resolved = resolve_delivery_date(tok_clean, str(message_time) if message_time else None)
            if isinstance(resolved, dict) and resolved.get('delivery_date'):
                settl_date = str(resolved['delivery_date']).replace('-', '')

    return {
        'trade_date': trade_date_str,
        'settl_type': settl_type,
        'settl_date': settl_date,
        'clear_speed': tok_clean,
    }


def _extract_tri_state_condition(text: str, pos_pat: str, neg_pat: str) -> str:
    """提取附加条件三态值：显式取消 -> '-1'，显式要求 -> '1'，未提及 -> ''（严禁用 '-1' 占位）。"""
    if re.search(neg_pat, text, re.I):
        return '-1'
    if re.search(pos_pat, text, re.I):
        return '1'
    return ''


def extract_trade_conditions(raw_text: str | None) -> dict[str, str]:
    """提取换券(exchange)、整量(whole)、续量(continuation)、返费(refund/refundNum)、做市商(market)。"""
    s = norm_spot_text(raw_text or '')
    if not s:
        return {
            'exchange': '',
            'whole': '',
            'continuation': '',
            'refund': '',
            'refund_num': '',
            'market': '',
        }

    exchange = _extract_tri_state_condition(
        s,
        pos_pat=r'换券',
        neg_pat=r'(?:取消|不|非|无|不要)\s*换券',
    )
    whole = _extract_tri_state_condition(
        s,
        pos_pat=r'整量|\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿|千万)?\s*整(?![\u4e00-\u9fff])',
        neg_pat=r'(?:取消|不|非|无|不要)\s*整量|可拆|不要求整量',
    )
    continuation = _extract_tri_state_condition(
        s,
        pos_pat=r'续量|可续',
        neg_pat=r'(?:取消|不|非|无|不要)\s*续量|不可续',
    )
    refund = _extract_tri_state_condition(
        s,
        pos_pat=r'返费|返点',
        neg_pat=r'(?:取消|不|非|无|不要)\s*(?:返费|返点)',
    )
    refund_num = ''
    if refund == '1':
        rn_m = re.search(r'(?:返费|返点)\s*[:：]?\s*(\d+(?:\.\d+)?)', s)
        if rn_m:
            refund_num = format_quebee_number(rn_m.group(1))

    market = _extract_tri_state_condition(
        s,
        pos_pat=r'做市商|做市券|做市(?![场])',
        neg_pat=r'(?:取消|不|非|无)\s*做市(?:商)?',
    )

    return {
        'exchange': exchange,
        'whole': whole,
        'continuation': continuation,
        'refund': refund,
        'refund_num': refund_num,
        'market': market,
    }
