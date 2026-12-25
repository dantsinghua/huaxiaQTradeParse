"""现券解析基础常量、正则与文本规范化工具（纯标准库，无同包依赖）。"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import re
import unicodedata

FULLWIDTH_MAP = str.maketrans('０１２３４５６７８９．％＋－−：，；（）～', '0123456789.%+--:,;()~')

BOND_CODE_FULL_RE = re.compile(
    r'(?<![0-9A-Za-z])(\d{6,9})\.(IB|SH|SZ|BJ)(?:\([^()\s]{1,6}\))?(?![A-Za-z])',
    re.I,
)

BOND_NAME_NO_YEAR_PAT = r'[\u4e00-\u9fff]{2,6}(?:KV|KY|YK|\d{0,3}(?:优先?[A-Z]{0,2}|次级?[A-Z]{0,2}|夹层[A-Z]{0,2}))\d{0,3}'

# 完整的期次、分层和品种括注必须优先于短形。无年份的中文主体需要额外的层级证据。
_BOND_LAYER = r'(?:优先?[A-Z]{0,2}\d{0,2}|次级?[A-Z]{0,2}\d{0,2}|夹层[A-Z]{0,2}\d{0,2}|[A-Z]{1,2}\d{0,2})'

_BOND_SERIES = rf'(?:\d{{1,4}}{_BOND_LAYER}?|优先?[A-Z]{{0,2}}\d{{0,2}}|次级?[A-Z]{{0,2}}\d{{0,2}}|夹层[A-Z]{{0,2}}\d{{0,2}})'

_BOND_NOTE = r'(?:\((?!\d{6,9}\))[^()\s]{1,8}\)){0,2}'


def _bond_year_pat(today: date | None = None) -> str:
    """券名年份覆盖 11 至当前年份后两位 + 2（如 2026 年接受 11~28），兼顾跨年及预发行新债。"""
    yy = (today or datetime.now(timezone(timedelta(hours=8))).date()).year % 100
    upper = min(99, max(11, yy + 2))
    return '(?:' + '|'.join(f'{y:02d}' for y in range(upper, 10, -1)) + ')'


BOND_YEAR_PAT = _bond_year_pat()

# 01~10 年老国债/政金债仅接受精确债种+期次，不放宽到任意两位数。
_OLD_TREASURY_BOND_PAT = r'(?:0[1-9]|10)(?:(?:附息|记账式|特别)?国债|国开(?:债|福)?|农发(?:债)?|进出口(?:债)?)\d{1,3}[A-Z]?'

# 分词后年份后紧跟的若是独立量价/议价/语气/中文金额补语词（如「14出」「14出三千万」「14左右的」「14报价」「14卖方」），
# 则前两位是收益率尾数，不是券名年份；以这些字开头的真实发行人词（来宾、收费、出版、能建、有色、都江堰……）先行分词保留；
# 「25进出口」「26出海01」不受影响。
_BOND_ISSUER_LEAD_WORDS = r'(?:来宾|收费|出版|能建|能源|能投|有色|都江堰|都市|都城|借款人)'

_CN_QTY_OBJ = r'[一二两三四五六七八九十百千万亿零壹贰叁肆伍陆柒捌玖拾佰仟]+(?:个)?(?:千万|百万|十万|万元?|亿元?|万|亿|千|百|笔|张|只|手)'

_QUOTE_LEAD_WORDS = (
    r'(?:(?:给你|给我|卖出|买入|出|收|卖|买|要|给|拿|来|点|借)(?:掉|完|了)?' + _CN_QTY_OBJ +
    r'|给你|给我|可以|没有|多少|卖出|买入|卖掉|买掉|出掉|点掉|收掉|拿掉|卖方|买方|卖家|买家|报价|报的|报了|报个'
    r'|左右|附近|上下|以上|以下|以内|以外|一线|一带|成交价?|没问题|行不行|成不成|怎么样|合适|看看|看下|问问|问下'
    r'|这笔|那笔|一笔|两笔|三笔|几笔|这个|那个|这边|那边|一下|一点|一些|还行|不错|不行|不能|不到|不掉|不了'
    r'|出|收|卖|买|要|给|拿|来|点|借|有|没|量|还|也|都|可|能|就|掉|的|吧|呢|吗|么|嘛|啊|呀|了|哈|啦|哦|呗|不'
    r'|价|(?i:bid|ofr|offer|done|tkn|gvn))'
)

# 只有「单独」的量价/口语词序列（其后不再接其他汉字，或接行权/到期/交割等术语）才判为价格尾数；
# 「26出海01」中「出海」的「海」不在量价口语词中，仍保留为券名。
BOND_YEAR_HEAD = (BOND_YEAR_PAT + r'(?!(?!' + _BOND_ISSUER_LEAD_WORDS + r')(?:' + _QUOTE_LEAD_WORDS
                  + r')+(?:(?![\u4e00-\u9fff])|(?=行权|到期|净价|全价|清算|交割)))')

# 两个价位间的选择、范围或条件，不构成“年份 + 主体 + 期次”。
PRICE_CHOICE_PAT = (
    r'(?<![0-9A-Za-z.])\d{2}\s*'
    r'(?:或者?|还是|不(?:行|成)(?:的话)?(?:再|就)?|能不能到?|可否到?|问到|给到|到|以上|以下|上下)'
    # 不能跨过第一只的期次与第二只的年份，也不能把两笔数量当成价格区间。
    r'\s*(?!\d{2}[\u4e00-\u9fffA-Za-z]{1,18}\d)\d{2,3}(?![0-9A-Za-z.%万亿年月日号])'
)

BOND_STRUCTURED_NAME_PAT = (
    r'(?<![0-9A-Za-z.])(?:'
    r'(?:' + BOND_YEAR_HEAD + r'[\u4e00-\u9fffA-Za-z]{1,18}|[A-Z]{1,3}\d{0,2}[\u4e00-\u9fff]{2,12}[A-Z]{0,5})'
    + _BOND_SERIES +
    r'|' + _OLD_TREASURY_BOND_PAT +
    r'|(?<![\u4e00-\u9fff])[\u4e00-\u9fff]{2,8}\d{1,4}(?!(?:KW?|ED?|W|BP)(?![A-Za-z0-9]))' + _BOND_LAYER +
    r')(?![A-Za-z0-9.%万亿年月日号])' + _BOND_NOTE
)

BOND_NAME_QUOTE_RE = re.compile(
    r'(?!' + PRICE_CHOICE_PAT + r')(?:' + BOND_STRUCTURED_NAME_PAT +
    r'|(?<![0-9A-Za-z.])' + BOND_YEAR_HEAD + r'[\u4e00-\u9fffA-Za-z]{1,18}[0-9A-Za-z]{0,10}' + _BOND_NOTE +
    r'|' + BOND_NAME_NO_YEAR_PAT +
    r'|G[A-Z]?\d{0,2}[\u4e00-\u9fffA-Za-z0-9]{2,10}'
    r'|新建元\d+[A-Z]?)'
)

_COMPLETE_BOND_NAME = re.compile(BOND_STRUCTURED_NAME_PAT)

_DIALOG_NUMBER_PAIR = re.compile(
    r'^\d{2}(?:万|亿|万元|亿元|kw?|w|e)?(?:还有|再|先|就|可以|能)?'
    r'(?:给[你我]?|出|要|拿|来|收|点|卖出?|买入?|还有|改|改为|改成|改到|换成|调整为|更正为|现在|到|加|减|涨|降|报|bid|ofr|offer)\d', re.I)

_SPOKEN_RATE_PHRASE_RE = re.compile(
    r'^\d{2}(?:'
    r'(?:左右|附近|上下|以上|以下|以内|以外|一线|一带|报价|卖方|买方|卖家|买家|可以|没问题|卖掉|买掉|出掉|点掉|收掉|拿掉|给我|给你)'
    r'|(?:卖出|买入|出|收|卖|买|要|给|拿|来|点|借)(?:掉|完|了)?' + _CN_QTY_OBJ +
    r')'
)


def _bond_name_matches(text: str, pattern=BOND_NAME_QUOTE_RE):
    """三个入口共享原文位置和排除条件。纯字母数字须有主体和可辨识的期次。"""
    # 前置判断排除了整个选择表达式，后一个尾数也不能与紧随的“还有吗”等凑成新券。
    choices = re.finditer(PRICE_CHOICE_PAT, text)
    choice = next(choices, None)
    for match in pattern.finditer(text):
        while choice and choice.end() <= match.start():
            choice = next(choices, None)
        if choice and match.start() >= choice.start():
            continue
        value = match[0]
        if (_DIALOG_NUMBER_PAIR.match(value)
                or _SPOKEN_RATE_PHRASE_RE.match(value)
                or re.match(r'^\d{2}(?:[日月年万亿千元天](?:\d+日?)?$|行权|到期|净价|全价|收益率)', value)
                or re.fullmatch(r'\d{2}(?:分钟|小时|个?[万亿]元?|收盘|开盘|日报|日评)', value)
                or re.fullmatch(r'\d+(?:Y|D|M|BP|KW?|W|ED?)|[0-9a-f]{6,}', value, re.I)
                or re.fullmatch(r'[\u4e00-\u9fff]{2,8}\d+(?:KW?|W|ED?|BP)', value, re.I)
                or re.search(r'(?:QT号?|席位号?|约定号)\s*[:：]?\s*$', text[max(0, match.start()-10):match.start()], re.I)):
            continue
        if (not re.search(r'[\u4e00-\u9fff]', value)
                and not re.fullmatch(r'\d{2}[A-Z]{2,10}\d{1,4}(?:[A-Z]{1,2}\d{0,2})?', value)):
            continue
        yield match


def _instrument_spans(text):
    """明确券码和完整期次优先占位，短称、价格缩写与账号不能靠外形占据数字。"""
    spans = [m.span() for m in BOND_CODE_FULL_RE.finditer(text)]
    spans.extend(m.span() for m in _bond_name_matches(text, _COMPLETE_BOND_NAME)
                 if not re.search(r'清算|交割|现改|改成|约定号|账户|户名|^(\d{2})?(?:今天|明天|票面|估值)', m[0]))
    return spans


def _bond_name_extension(short: str | None, full: str | None) -> bool:
    """只接受未落期次的简称补齐。已有期次或层级不是另一笔更长简称的前缀。"""
    old, new = (re.sub(r'\([^()]*\)|\s+', '', str(name or '')).upper() for name in (short, full))
    if not old or not new.startswith(old) or old == new:
        return False
    if re.search(r'\d+[A-Z]{0,2}\d*$|优先?[A-Z]{0,2}\d{0,2}$|次级?[A-Z]{0,2}\d{0,2}$|夹层[A-Z]{0,2}\d{0,2}$', re.sub(r'^\d{2}', '', old)):
        return False
    return bool(re.fullmatch(r'(?:[A-Z]{1,5})?' + _BOND_SERIES, new[len(old):]))


TENOR_TOKEN_RE = re.compile(
    r'(?<![0-9A-Za-z.])(?:\d+(?:\.\d+)?\s*[YDyd](?:\s*\(\s*休\s*\d+\s*\))?(?:\s*\+\s*(?:N|NY|\d+(?:\.\d+)?\s*[YDyd])(?:\s*\(\s*休\s*\d+\s*\))?)?(?:\s*\(\s*休\s*\d+\s*\))?)(?![0-9A-Za-z])'
)

RATING_TOKEN_RE = re.compile(
    r'(?<![A-Za-z0-9])(?:AAA|AA\+|AA-|AA|A\+|A-1|A)(?:\s*/\s*(?:AAA|AA\+|AA-|AA|A\+|A-1|--|-))?(?![A-Za-z0-9])'
)

_BOOK_UNIT = r'(?:kw|k|ed|e|w|[百千]万元?|个亿|亿元|万元|亿|万)'

# 年月日不能混用“/”和“.”，交错双边盘口的买量/卖价不能被当成清算日期。
_SETTLEMENT_YMD = (
    r'(?!\d{4}/\d+\.\d+)'
    r'\d{4}[-/.](?:1[0-2]|0?[1-9])[-/.](?:3[01]|[12]\d|0?[1-9])(?:\s*\+\s*\d+)?'
)

_SETTLEMENT_MMDD = r'(?:0?[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\s*\+\s*[0-9](?!\s*(?i:万|亿|kw?|w|e))'

_SETTLEMENT_CN = (
    r'(?:1[0-2]|0?[1-9])月(?:3[01]|[12]\d|0?[1-9])'
    r'(?:[日号]?(?:\s*\+\s*\d+|\s*交易所)|[日号])'
)

_SETTLEMENT_MONTH_DAY = (
    r'(?:1[0-2]|0?[1-9])(?:\.(?:3[01]|[12]\d|0?[1-9])\s*(?:\+\s*\d+|交易所)'
    r'|/(?:3[01]|[12]\d|0?[1-9])\s*\+\s*[01](?!\s*[万亿]))'
)

SETTLEMENT_DATE_TOKEN_RE = re.compile(
    r'(?<![0-9.])'
    r'(?:'
    rf'{_SETTLEMENT_YMD}'
    rf'|{_SETTLEMENT_MMDD}'
    rf'|{_SETTLEMENT_MONTH_DAY}'
    rf'|{_SETTLEMENT_CN}'
    r')'
    r'(?![0-9A-Za-z.%])'
)

SETTLEMENT_TOKEN_RE = re.compile(
    r'(?<![0-9.])'
    r'(?:'
    rf'{_SETTLEMENT_YMD}'
    rf'|{_SETTLEMENT_MMDD}'
    rf'|{_SETTLEMENT_MONTH_DAY}'
    rf'|{_SETTLEMENT_CN}'
    r'|(?:(?:交割|清算|结算)\s*[:：]?\s*)(?:1[0-2]|0?[1-9])\.(?:3[01]|[12]\d|0?[1-9])'
    r'|(?:1[0-2]|0?[1-9])\.(?:3[01]|[12]\d|0?[1-9])(?=\s*(?:交割|清算|结算))'
    r'|(?:今天|今日|明天|明日)\s*\+\s*\d+'
    r'|[Tt]\s*\+\s*\d+'
    r')'
    r'(?![0-9A-Za-z.%])'
    rf'|(?<!估值)(?<!估值\s)(?<![0-9A-Za-z.+\-*万亿])\+\d{{1,2}}(?![0-9.]|,\d|bp|BP|\s*(?i:{_BOOK_UNIT}))'
)

EXPLICIT_INTEGER_YIELD_RE = re.compile(
    r'(?<![0-9A-Za-z.+\-])([1-9]|1[0-2])(?![0-9.])\s*(?:%\s*(行权|到期)?|(行权|到期))'
)

BROKER_NAMES = ('平安利顺', '国利', '平安', '上田八木', '上田', '信唐', '利顺', '国际', '中诚', 'tullett')

# 中介/经纪商名称及其编号前缀（「【国利】」「信唐 1)」「… 国利」「【平安利顺】」）对解析判断没有意义：所有判断前一律当装饰剥离。
# 无括号/无冒号标签的裸中介名（尤其是「平安」「中诚」等机构同名简称）仅在行首/行尾独立位置剥离，
# 绝不剥离紧接数字报价（如「平安475出」）、转让动词（出给/卖给/买自/给/to）或回单买卖方位置。
_BROKER_NAME_ALT = '平安利顺|上田八木|上田|国利|国际|中诚|平安|利顺|信唐|tullett'

_BROKER_RIGHT_GUARD = (
    r'(?!'
    r'[A-Za-z\u4e00-\u9fff0-9]'
    r'|\s+\d+(?:\.\d+)?\s*%?\s*(?:卖出|买入|出|收|卖|买|要|(?i:ofr|offer|bid)(?![A-Za-z]))'
    r'|\s+\d{1,4}(?:\.\d+)?%?(?=$|[\s，,；;、/])'
    r'|\s+(?:卖出|买入|出|收|卖|买|要)\s*\d{1,4}(?:\.\d+)?%?(?=$|[\s，,；;、/])'
    r'|\s+(?:卖出给|出给|出\(给\)|卖给|买自|给|(?i:to|tkn|taken|gvn|given)(?![A-Za-z]))'
    r')'
)

_BROKER_LINE_END_LEFT_GUARD_RE = re.compile(
    r'(?:卖出给|出给|出\(给\)|卖给|买自|给|(?<![A-Za-z])(?:to|tkn|taken|gvn|given)'
    r'|(?:卖出方|买入方|卖方|买方|交易对手|对手方?|对手|买方机构|卖方机构|对方机构|机构)\s*[:：]?)\s*$',
    re.I,
)

BROKER_DECOR_RE = re.compile(
    r'[【\[]\s*(?:' + _BROKER_NAME_ALT + r')\s*[】\]]'
    r'|^\s*(?:' + _BROKER_NAME_ALT + r')\s*[:：]'
    r'|^\s*(?P<lead_bare>' + _BROKER_NAME_ALT + r')' + _BROKER_RIGHT_GUARD +
    r'|(?<=\s)(?P<tail_bare>' + _BROKER_NAME_ALT + r')(?=\s*$)',
    re.I | re.M,
)

_LEADING_LEG_NO_RE = re.compile(r'^(\s*)\d{1,2}\s*[)）]')


def strip_broker_decor(text: str, *, drop_leg_no: bool = True) -> str:
    """把中介名与中介编号前缀替换成等长空格（保持下标对齐）。drop_leg_no=True 时同时去掉行首的「1)」单条编号。"""
    if not text:
        return text
    out_lines = []
    seen_broker = False
    for line in str(text).split('\n'):
        stripped_any = False

        def _repl(m: re.Match) -> str:
            nonlocal stripped_any
            if m.group('tail_bare') is not None and _BROKER_LINE_END_LEFT_GUARD_RE.search(line[:m.start()]):
                return m.group(0)
            stripped_any = True
            return ' ' * len(m.group(0))

        line2 = BROKER_DECOR_RE.sub(_repl, line)
        if stripped_any:
            seen_broker = True
        if drop_leg_no and (stripped_any or seen_broker):
            line2 = _LEADING_LEG_NO_RE.sub(lambda m: m.group(1) + ' ' * (len(m.group(0)) - len(m.group(1))), line2)
        out_lines.append(line2)
    return '\n'.join(out_lines)


PLACEHOLDER_NOISE_RE = re.compile(
    r'\[/(?:face|pic|file|image|audio|video)/[^\]]+\]|\[(?:图片|表情|文件|语音|视频|image|pic|emoji)\]',
    re.I,
)


def strip_placeholder_noise(text: str | None) -> str:
    if not text:
        return ''
    return PLACEHOLDER_NOISE_RE.sub(' ', str(text))


def norm_spot_text(text: str | None) -> str:
    if not text:
        return ''
    cleaned = re.sub(r'[\u200b\u200c\u200d\ufeff\u2060]', '', str(text))
    cleaned = unicodedata.normalize('NFKC', cleaned).translate(FULLWIDTH_MAP)
    return cleaned.replace('\r\n', '\n').replace('\r', '\n')


def infer_market(code: str, explicit_market: str | None = None) -> str | None:
    if explicit_market:
        return explicit_market.upper()
    if not code or not code.isdigit():
        return None
    if len(code) in (7, 9):
        return 'IB'
    if len(code) == 8 and code.startswith(('09', '10', '11', '23', '24', '27', '31')):
        return 'IB'
    if len(code) == 6:
        # 年份＋00（国债）或 02（国开）＋期次。显式市场已在函数入口优先返回。
        if re.fullmatch(r'(?:19|2\d)0[02]\d{2}', code):
            return 'IB'
        if code.startswith(('11', '13', '14')):
            return 'SZ' if code.startswith(('13', '14')) else 'SH'
        if code.startswith(('15', '17', '18', '24', '25', '26', '28')):
            return 'SH'
        if code.startswith('52'):
            return 'SZ'
    return None


def split_code_market(token: str) -> tuple[str, str | None]:
    token = token.strip()
    m = re.match(r'^(\d{6,9})(?:\.(IB|SH|SZ|BJ))?', token, re.I)
    if not m:
        return token, None
    code, mkt = m.group(1), m.group(2)
    return code, infer_market(code, mkt)


def is_non_spot_message(text: str) -> bool:
    """保留兼容接口：质押券/验券折扣多券语料现已支持直接解析为多条结构化债券报价，不再跳过。"""
    return False


_CN_TZ = timezone(timedelta(hours=8))

# 价型后紧接明确金额或「待定/未定」时，标记属于后面而非前面券名期号或报量的后缀；分隔符互斥避免回溯爆炸。
_CASH_OPT_OPEN = r'(?:[:：]\s*(?:[【\[(]\s*)?|\s+(?:[:：]\s*)?(?:[【\[(]\s*)?|[【\[(]\s*)?'

_CASH_SUFFIX_BOUNDARY = (
    rf'(?!{_CASH_OPT_OPEN}\d{{1,3}}(?:\.\d+)?'
    rf'(?![\d.]|\s*(?:%|(?i:{_BOOK_UNIT})|行权|到期|\+[012](?!\d))))'
    r'(?!\s*(?:待定|待确认|待核|待补|待报|未定|未确定|另议|暂定|商议|待议))'
)

_SPOT_MARKED_CASH_RE = re.compile(
    rf'(?P<before>净价|全价){_CASH_OPT_OPEN}(?P<num>\d{{1,3}}(?:\.\d+)?)(?![\d.%万亿])'
    r'|(?:(?<![A-Za-z0-9.\u4e00-\u9fff])|(?<=[报价出收买卖给点拿到为成按改约是在以]))(?P<val>\d{1,3}(?:\.\d+)?)[ \t]*(?P<after>净价|全价)'
    + _CASH_SUFFIX_BOUNDARY
)


def _extract_broker(text: str) -> str | None:
    m = re.search(r'【(国利|平安|上田|信唐|利顺|国际|中诚)】', text)
    if m:
        return m.group(1)
    for b in BROKER_NAMES:
        if re.search(r'(?:^|\s)' + re.escape(b) + r'(?:\s|$)', text):
            return b
    return None


_SIDE_WORD_RE = re.compile(r'(?<![a-z])(ofr|offer|bid)(?![a-z])', re.I)

_TABLE_CODE_RE = re.compile(r'(\d{6,9})(?:\.(IB|SH|SZ|BJ))?', re.I)

_MARKET_AMOUNT = r'(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?(?:kw?|ed?|w|千万|亿元?|万元?)?'

_DIRECTED_PROPOSAL_RE = re.compile(
    rf'(?:^|[\s,;、。])(?P<proposal>(?P<price>\d{{1,2}}\.\d+)%?\s*给[你我]\s*'
    rf'(?P<amount>{_MARKET_AMOUNT}))\s*[!。~]*$', re.I,
)
