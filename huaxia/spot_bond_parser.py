"""现券（Spot Bond）二级市场语料解析核心（纯标准库，可直接内嵌 Dify Python3 Code 节点）。

支持能力：
1. 私域行情与批量报价格式化：国利/平安/上田/信唐/利顺双边盘口（左Bid/右Ofr）、串行折行行情、无换行长段落批量报价、表格做市报价、单边请示报价。
2. 非规范性数字识别：
   - 2/3/4位收益率尾数简写（如锚点1.985%下"985"->1.985%，锚点2.2575%下"2575"->2.2575%，锚点2.01%下"015"->2.015%，锚点2.27%下"27"->2.27%）；
   - 整数收益率（如"2bid"、"2是吧"->2.0%）；
   - 估值加减点（如"估值+3"->中债估值+3bp）；
   - 现券数量黑话换算（基准单位：万元；2k/2kw=2000万，1e/1ED=10000万，500w=500万，1000*+4000*=5000万，2+2分笔等）。
3. 成交明细与确认单解析：经纪商成交回执（【平安】/【国利】/【上田】/【利顺】/信唐/单券汇总）、自谈净价成交单、机器人首次/二次成交确认。
4. 非现券语料过滤：回购质押指令（押券+折扣率）、验券对券清单自动识别为 IGNORE_NON_SPOT。
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import math
import re
import unicodedata

if 'classify_institution_tier' not in globals():
    from huaxia.identity import classify_institution_tier, is_own_trader_name, matches_own_org_alias

if 'parse_amount_expression' not in globals():
    from huaxia.amount_expression import (
        AMOUNT_NUMBER_PATTERN, AMOUNT_UNIT_PATTERN, amount_expression_spans, chinese_amount_view, parse_amount_expression,
    )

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
# 两个价位间的选择、范围或条件，不构成“年份 + 主体 + 期次”。
PRICE_CHOICE_PAT = (
    r'(?<![0-9A-Za-z.])\d{2}\s*'
    r'(?:或者?|还是|不(?:行|成)(?:的话)?(?:再|就)?|能不能到?|可否到?|问到|给到|到|以上|以下|上下)'
    # 不能跨过第一只的期次与第二只的年份，也不能把两笔数量当成价格区间。
    r'\s*(?!\d{2}[\u4e00-\u9fffA-Za-z]{1,18}\d)\d{2,3}(?![0-9A-Za-z.%万亿年月日号])'
)
BOND_STRUCTURED_NAME_PAT = (
    r'(?<![0-9A-Za-z.])(?:'
    r'(?:\d{2}[\u4e00-\u9fffA-Za-z]{1,18}|[A-Z]{1,3}\d{0,2}[\u4e00-\u9fff]{2,12}[A-Z]{0,5})'
    + _BOND_SERIES +
    r'|(?<![\u4e00-\u9fff])[\u4e00-\u9fff]{2,8}\d{1,4}(?!(?:KW?|ED?|W|BP)(?![A-Za-z0-9]))' + _BOND_LAYER +
    r')(?![A-Za-z0-9.%万亿年月日号])' + _BOND_NOTE
)
BOND_NAME_QUOTE_RE = re.compile(
    r'(?!' + PRICE_CHOICE_PAT + r')(?:' + BOND_STRUCTURED_NAME_PAT +
    r'|(?<![0-9A-Za-z.])[0-9]{2}[\u4e00-\u9fffA-Za-z]{1,18}[0-9A-Za-z]{0,10}' + _BOND_NOTE +
    r'|' + BOND_NAME_NO_YEAR_PAT +
    r'|G[A-Z]?\d{0,2}[\u4e00-\u9fffA-Za-z0-9]{2,10}'
    r'|新建元\d+[A-Z]?)'
)
_COMPLETE_BOND_NAME = re.compile(BOND_STRUCTURED_NAME_PAT)
_DIALOG_NUMBER_PAIR = re.compile(
    r'^\d{2}(?:万|亿|万元|亿元|kw?|w|e)?(?:还有|再|先|就|可以|能)?'
    r'(?:给[你我]?|出|要|拿|来|收|点|卖出?|买入?|还有|改|改为|改成|改到|换成|调整为|更正为|现在|到|加|减|涨|降|报|bid|ofr|offer)\d', re.I)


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
# 中介/经纪商名称及其编号前缀（「【国利】」「信唐 1)」「… 平安」「【平安利顺】」）对解析判断没有意义：所有判断前一律当装饰剥离。
# 只剥独立出现的名称（前后不紧邻汉字/字母）和【】标签，避免误伤「中诚汇鑫15」这类以中介同名词开头的账户名。
_BROKER_NAME_ALT = '平安利顺|上田八木|上田|国利|国际|中诚|平安|利顺|信唐|tullett'
BROKER_DECOR_RE = re.compile(
    r'[【\[]\s*(?:' + _BROKER_NAME_ALT + r')\s*[】\]]'
    r'|^\s*(?:' + _BROKER_NAME_ALT + r')\s*[:：]'
    r'|(?<![0-9A-Za-z\u4e00-\u9fff])(?:' + _BROKER_NAME_ALT + r')(?![A-Za-z\u4e00-\u9fff])',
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
        had_broker = bool(BROKER_DECOR_RE.search(line))
        if had_broker:
            seen_broker = True
        line2 = BROKER_DECOR_RE.sub(lambda m: ' ' * len(m.group(0)), line)
        if drop_leg_no and (had_broker or seen_broker):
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


def _parse_discount_quote_list(s: str) -> list[dict] | None:
    """解析验券/质押折扣多券报价清单（如批量语料 C29：借出账户: 如意宝 交易期限: 7 ×、102583203、25济城建集MTN002、0.00折...）。"""
    if '折' not in s:
        return None
    item_re = re.compile(
        r'(?:([√✓×✕✗])\s*[、,，]\s*)?'
        r'(\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?)\s*[、,，]\s*'
        r'([^\s、,，]+)\s*[、,，]\s*'
        r'(\d+(?:\.\d+)?)\s*折'
        r'(?:\s*[、,，]\s*永续\s*[:：]\s*(是|否))?'
        r'(?:\s*[、,，]\s*次级\s*[:：]\s*(是|否))?',
        re.I,
    )
    matches = list(item_re.finditer(s))
    if len(matches) < 2:
        return None

    acc_m = re.search(r'(?:借出账户|借入账户|账户)\s*[:：]\s*([^\s、,，]+)', s)
    account_raw = acc_m.group(1).strip() if acc_m else None
    tenor_m = re.search(r'(?:交易期限|期限)\s*[:：]\s*(\d+\s*[天DdYy年]?)', s)
    tenor_raw = None
    if tenor_m:
        t_val = tenor_m.group(1).replace(' ', '')
        tenor_raw = (t_val + 'D') if t_val.isdigit() else t_val

    quotes = []
    for m in matches:
        mark, code_tok, bname, disc_s, perp_s, sub_s = m.groups()
        code, mkt = split_code_market(code_tok)
        disc_pct = float(disc_s)
        eligible = True if mark in ('√', '✓') else (False if mark in ('×', '✕', '✗') else (disc_pct > 0))
        tags = ['质押折扣报价', '可押' if eligible else '不可押']
        if account_raw:
            tags.append(f'账户:{account_raw}')
        if perp_s == '是':
            tags.append('永续')
        if sub_s == '是':
            tags.append('次级')
        quotes.append({
            'bond_code': code,
            'market': mkt,
            'bond_name': bname.strip(),
            'tenor_raw': tenor_raw,
            'exercise_flag': None,
            'quote_side': 'pledge_quote', 'side_source': 'structure',  # 质押折扣类：方向由报价结构决定
            'bid_yield_pct': None,
            'ofr_yield_pct': None,
            'bid_volume_wan': None,
            'ofr_volume_wan': None,
            'bid_volume_parts_wan': [],
            'ofr_volume_parts_wan': [],
            'yield_pct': None,
            'volume_wan': None,
            'net_price': None,
            'discount_pct': disc_pct,
            'discounted_volume_wan': None,
            'eligibility': '可押' if eligible else '不可押',
            'perpetual_flag': (perp_s == '是') if perp_s else None,
            'subordinated_flag': (sub_s == '是') if sub_s else None,
            'account_raw': account_raw,
            'valuation_cnbd': None,
            'valuation_csi': None,
            'coupon_pct': None,
            'rating_raw': None,
            'settlement_raw': None,
            'broker_raw': None,
            'price_notation': 'DISCOUNT_QUOTE',
            'raw_price_token': f'{disc_s}折',
            'anchor_yield_pct': None,
            'tags': tags,
            'evidence_text': m.group(0).strip(),
        })
    return quotes


def _parse_repo_pledge_quotes(s: str) -> list[dict] | None:
    """解析带『押券:』的多券质押报价指令（如现券测试场景 D4/A003：... 7天 1.4200% 20000w整 T+0 押券: 102483781 24新华水力MTN001 5000w 95.00% 4750w ...）。"""
    pledge_split = re.search(r'押券\s*[:：]\s*', s)
    if not pledge_split:
        return None
    header = s[:pledge_split.start()]
    body = s[pledge_split.end():]

    tenor_m = re.search(r'(?<![0-9.])(\d+\s*[天DdYy]|隔夜)(?![0-9A-Za-z])', header)
    tenor_raw = tenor_m.group(1).replace(' ', '') if tenor_m else None
    rate_m = re.search(r'(?<![0-9.])(\d+\.\d+)%', header)
    repo_rate = float(rate_m.group(1)) if rate_m else None
    settle_m = re.search(r'(T\+[01]|明天\+0|今天\+[01])', header, re.I)
    settlement_raw = settle_m.group(1).upper() if settle_m else None

    # 格式A：券码 + 券名 + 券面量 + 折扣率% + [折后量]
    pat_a = re.compile(
        r'(?<![0-9])(\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?)\s+'
        r'([^\s,，;；]+)\s+'
        r'(\d+(?:\.\d+)?\s*(?:kw|k|e|w|千万|亿|万))\s+'
        r'(\d+(?:\.\d+)?)%'
        r'(?:\s+(\d+(?:\.\d+)?\s*(?:kw|k|e|w|千万|亿|万)))?',
        re.I,
    )
    # 格式B：[券码] + 券名 + 折扣率% + 券面量
    pat_b = re.compile(
        r'(?:(?<![0-9])(\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?)\s+)?'
        r'(2[0-6][\u4e00-\u9fffA-Za-z0-9()（）]{3,22})\s+'
        r'(\d+(?:\.\d+)?)%\s+'
        r'(\d+(?:\.\d+)?\s*(?:kw|k|e|w|千万|亿|万))',
        re.I,
    )

    quotes = []
    matches_a = list(pat_a.finditer(body))
    if matches_a:
        for m in matches_a:
            code_tok, bname, face_raw, disc_s, disc_vol_raw = m.groups()
            code, mkt = split_code_market(code_tok)
            face_wan, _ = parse_volume_expr(face_raw)
            disc_wan, _ = parse_volume_expr(disc_vol_raw) if disc_vol_raw else (None, [])
            disc_pct = float(disc_s)
            quotes.append({
                'bond_code': code,
                'market': mkt,
                'bond_name': bname.strip(),
                'tenor_raw': tenor_raw,
                'exercise_flag': None,
                'quote_side': 'pledge_quote', 'side_source': 'structure',  # 质押折扣类：方向由报价结构决定
                'bid_yield_pct': None,
                'ofr_yield_pct': repo_rate,
                'bid_volume_wan': None,
                'ofr_volume_wan': face_wan,
                'bid_volume_parts_wan': [],
                'ofr_volume_parts_wan': [face_wan] if face_wan else [],
                'yield_pct': repo_rate,
                'volume_wan': face_wan,
                'net_price': None,
                'discount_pct': disc_pct,
                'discounted_volume_wan': disc_wan,
                'eligibility': '可押' if disc_pct > 0 else '不可押',
                'valuation_cnbd': None,
                'valuation_csi': None,
                'coupon_pct': None,
                'rating_raw': None,
                'settlement_raw': settlement_raw,
                'broker_raw': None,
                'price_notation': 'PLEDGE_REPO',
                'raw_price_token': f'{repo_rate}%/{disc_s}%折' if repo_rate is not None else f'{disc_s}%折',
                'anchor_yield_pct': repo_rate,
                'tags': ['质押押券报价'],
                'evidence_text': m.group(0).strip(),
            })
        return quotes

    matches_b = list(pat_b.finditer(body))
    if matches_b:
        for m in matches_b:
            code_tok, bname, disc_s, face_raw = m.groups()
            code, mkt = split_code_market(code_tok) if code_tok else (None, None)
            face_wan, _ = parse_volume_expr(face_raw)
            disc_pct = float(disc_s)
            quotes.append({
                'bond_code': code,
                'market': mkt,
                'bond_name': bname.strip(),
                'tenor_raw': tenor_raw,
                'exercise_flag': None,
                'quote_side': 'pledge_quote', 'side_source': 'structure',  # 质押折扣类：方向由报价结构决定
                'bid_yield_pct': None,
                'ofr_yield_pct': repo_rate,
                'bid_volume_wan': None,
                'ofr_volume_wan': face_wan,
                'bid_volume_parts_wan': [],
                'ofr_volume_parts_wan': [face_wan] if face_wan else [],
                'yield_pct': repo_rate,
                'volume_wan': face_wan,
                'net_price': None,
                'discount_pct': disc_pct,
                'discounted_volume_wan': round(face_wan * disc_pct / 100.0, 4) if face_wan else None,
                'eligibility': '可押' if disc_pct > 0 else '不可押',
                'valuation_cnbd': None,
                'valuation_csi': None,
                'coupon_pct': None,
                'rating_raw': None,
                'settlement_raw': settlement_raw,
                'broker_raw': None,
                'price_notation': 'PLEDGE_REPO',
                'raw_price_token': f'{repo_rate}%/{disc_s}%折' if repo_rate is not None else f'{disc_s}%折',
                'anchor_yield_pct': repo_rate,
                'tags': ['质押押券报价'],
                'evidence_text': m.group(0).strip(),
            })
        return quotes
    return None


def parse_volume_expr(expr: str) -> tuple[float | None, list[float]]:
    """先去掉盘口空档与注记，剩余完整分项共用金额换算，不可跳过非法分项。"""
    cleaned = re.sub(r'\(\s*\*?[^()]*\)', '', norm_spot_text(expr)).replace('*', '').strip()
    if '-' in cleaned:
        # 「--*+3000*」表示第一个盘口为空。负的交易量不是空档。
        cleaned = '+'.join(p for p in cleaned.split('+') if p.strip() not in ('--', '-'))
    return parse_amount_expression(cleaned, domain='spot', allow_zero=True)


def parse_single_volume(token: str) -> float | None:
    if '+' in token or '＋' in token:
        return None
    return parse_amount_expression(token, domain='spot', allow_zero=True)[0]


def resolve_shorthand_yield(
    digits_token: str,
    anchor_yield: float | None,
    max_bp_diff: float | None = 45.0,
) -> float | None:
    """将 2/3/4 位非规范性尾数（如 '985'、'2575'、'015'、'27'）结合上下文锚点还原为完整收益率(%)。"""
    s = digits_token.strip()
    if anchor_yield is None or not re.fullmatch(r'\d{2,4}', s):
        return None
    try:
        anchor = Decimal(str(anchor_yield))
    except InvalidOperation:
        return None
    if not (Decimal('0.3') <= anchor <= Decimal('15.0')):
        return None

    scale = Decimal(10) ** len(s)
    frac = Decimal(s) / scale
    base_int = int(anchor)
    candidates = [Decimal(base_int + d) + frac for d in (-1, 0, 1) if base_int + d >= 0]
    if not candidates:
        return None
    best = min(candidates, key=lambda c: abs(c - anchor))
    ties = [c for c in candidates if abs(c - anchor) == abs(best - anchor)]
    if len(ties) != 1:
        return None
    diff_bp = abs(best - anchor) * Decimal(100)
    if max_bp_diff is None or diff_bp <= Decimal(str(max_bp_diff)):
        return float(best)
    return None


def resolve_integer_yield(digit_token: str, anchor_yield: float | None, max_bp_diff: float = 25.0) -> float | None:
    """识别 '2bid'、'2？'、'2是吧' 这类整数收益率（在锚点接近 2.00% 时还原为 2.0）。"""
    s = digit_token.strip()
    if not re.fullmatch(r'[1-9]', s):
        return None
    val = Decimal(s)
    if anchor_yield is None:
        return float(val) if Decimal('1') <= val <= Decimal('8') else None
    anchor = Decimal(str(anchor_yield))
    if abs(val - anchor) * Decimal(100) <= Decimal(str(max_bp_diff)):
        return float(val)
    return None


_CN_TZ = timezone(timedelta(hours=8))


def _parse_beijing_date(message_time) -> date | None:
    """将 ISO-8601（含 Z / ±HH:MM 偏移）或秒/毫秒/微秒级时间戳统一换算为北京时间（UTC+8）自然日；
    无时区信息的本地日期/时间字符串按北京时间原样提取日期。"""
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
        try:
            return datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(_CN_TZ).date()
        except (OverflowError, OSError, ValueError):
            return None
    s = str(message_time).strip()
    if not s:
        return None
    if re.fullmatch(r'[+-]?\d+(?:\.\d+)?', s):
        ts = float(s)
        if not math.isfinite(ts) or abs(ts) > 1e17:
            return None
        if abs(ts) >= 1e14:
            ts /= 1e6
        elif abs(ts) >= 1e11:
            ts /= 1e3
        try:
            return datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(_CN_TZ).date()
        except (OverflowError, OSError, ValueError):
            return None
    m_date = re.match(r'^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})(.*)$', s)
    if not m_date:
        return None
    yr, mo, dy, rest = int(m_date.group(1)), int(m_date.group(2)), int(m_date.group(3)), m_date.group(4)
    iso_cand = f'{yr:04d}-{mo:02d}-{dy:02d}' + rest
    if iso_cand.endswith(('Z', 'z')):
        iso_cand = iso_cand[:-1] + '+00:00'
    if rest.strip():
        try:
            dt = datetime.fromisoformat(iso_cand)
            if dt.tzinfo is not None:
                return dt.astimezone(_CN_TZ).date()
            return dt.date()
        except ValueError:
            pass
    try:
        return date(yr, mo, dy)
    except ValueError:
        return None


def _parse_ref_date_and_year(message_time: str | int | float | None) -> tuple[date, int]:
    """从 message_time 提取北京时间参考公历日期与参考年份；若无有效日期则取北京当天自然日。"""
    today_dt = datetime.now(_CN_TZ).date()
    parsed = _parse_beijing_date(message_time)
    if parsed is not None and parsed.year >= 2000:
        return parsed, parsed.year
    return today_dt, today_dt.year


def round_half_up_2(val: float | int | Decimal | None) -> float | None:
    """估值±xbp保留两位小数四舍五入（ROUND_HALF_UP）。"""
    if val is None or isinstance(val, bool):
        return None
    try:
        return float(Decimal(str(val)).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError, TypeError):
        return None


def format_yield_tick(val: float | int | Decimal | None) -> float | None:
    """非『估值±x』报价原样保留原始有效小数精度，不做2位小数四舍五入或截断（仅消除二进制浮点噪点，如 2.015、1.4825、99.12345 原样保留）。"""
    if val is None or isinstance(val, bool):
        return None
    try:
        return float(Decimal(str(round(float(val), 8))).normalize())
    except (InvalidOperation, ValueError, TypeError):
        return None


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


def extract_price_form_token(
    text: str,
    *,
    anchor_net: float | None = None,
    anchor_full: float | None = None,
) -> dict | None:
    """显式价型优先，能确认是现金价但未区分净全时采用净价。保留锚点尾数的语义。"""
    if not text:
        return None

    def _resolve_clean_dirty_shorthand(digits_s: str, anchor: float | None) -> float:
        frac = Decimal(digits_s) / (Decimal(10) ** len(digits_s))
        if anchor is not None and 50.0 <= float(anchor) <= 200.0:
            anc_d = Decimal(str(anchor))
            base = int(anc_d)
            cands = [Decimal(base + d) + frac for d in (-1, 0, 1) if base + d >= 50]
            return float(min(cands, key=lambda c: abs(c - anc_d)))
        return float(Decimal(100) + frac)

    bond_spans = _instrument_spans(text)
    m = None
    for cand in _SPOT_MARKED_CASH_RE.finditer(text):
        price_span = cand.span('val' if cand['val'] is not None else 'num')
        if any(a < price_span[1] and b > price_span[0] for a, b in bond_spans):
            continue
        m = cand
        break
    if m:
        form = m['before'] or m['after']
        raw = m['num'] or m['val']
        anchor = anchor_net if form == '净价' else anchor_full
        short = len(raw) == 2 and '.' not in raw and (anchor is not None or bool(m['after']))
        return {
            'price_form': form,
            'value': _resolve_clean_dirty_shorthand(raw, anchor) if short else float(raw),
            'raw_token': m[0].strip(),
            'span': m.span(),
            'is_shorthand': short,
        }
    # 口语层已遮罩券码、期限及账户等元数据。裸量和双边报价须由各自的解析器定性。
    if re.search(r'净价|全价|估值|中债|中证|票面|约定号|行权日|到期日', text):
        return None
    hits = _price_candidates(text)
    if len(hits) == 1:
        a, b, price = hits[0]
        val = price.get('value')
        if price['kind'] == 'N' and isinstance(val, (int, float)) and 10.0 <= float(val) <= 500.0:
            return {
                'price_form': '净价', 'value': val, 'raw_token': text[a:b].strip(),
                'span': (a, b), 'is_shorthand': False,
            }
    return None


def format_deal_price_display(
    yield_pct: float | None,
    *,
    net_price: float | None = None,
    full_price: float | None = None,
    price_form: str | None = None,
) -> tuple[str, float | None, str | None]:
    """标准化成交价格与报价形式：
    - 默认收益率（如 2.39）：返回 ('收益率', 2.39, '2.39')
    - 净价（如 99.19）：返回 ('净价', 99.19, '净价99.19')
    - 全价（如 103.67）：返回 ('全价', 103.67, '103.67全价')
    """
    if price_form == '全价' or (full_price is not None and yield_pct is None):
        v = full_price
        disp = f'{Decimal(str(v)).normalize():f}全价' if isinstance(v, (int, float)) else None
        return '全价', v, disp
    if price_form == '净价' or (net_price is not None and yield_pct is None):
        v = net_price
        disp = f'净价{Decimal(str(v)).normalize():f}' if isinstance(v, (int, float)) else None
        return '净价', v, disp
    if yield_pct is not None:
        yt = format_yield_tick(yield_pct)
        if yt is not None:
            d_yt = Decimal(str(yt)).normalize()
            s_yt = format(d_yt, 'f')
            if '.' not in s_yt:
                disp = s_yt
            else:
                int_p, frac_p = s_yt.split('.', 1)
                # 诸如 2.39 -> '2.39', 2.015 -> '2.015', 2.2175 -> '2.2175', 2.3 -> '2.3'
                disp = f'{int_p}.{frac_p}' if frac_p else int_p
            return '收益率', yt, disp
        return '收益率', yield_pct, f'{yield_pct:g}'
    if full_price is not None:
        return '全价', full_price, f'{full_price:g}全价'
    if net_price is not None:
        return '净价', net_price, f'净价{net_price:g}'
    return (price_form or '收益率'), None, None


def classify_settlement_form(settlement_raw: str | None) -> str | None:
    """区分清算形式：'日期+x'（如 12.10+0）、'纯日期'（如 12.10 / 12月10日 / 12.03交易所）、'T+x'（如 T+0/T+1）、'+x'（无T的 +0/+1）。"""
    if not settlement_raw:
        return None
    tok = re.sub(r'^(?:交割|清算|结算)[:：]?', '', re.sub(r'\s+', '', str(settlement_raw)).strip())
    if not tok:
        return None
    if re.fullmatch(_SETTLEMENT_MMDD, tok) or re.match(r'^(?:\d{4}[-/.]\d{1,2}[-/.]\d{1,2}|\d{1,2}[./]\d{1,2}|\d{1,2}月\d{1,2}[日号]?)\+\d+$', tok):
        return '日期+x'
    if re.match(r'^[Tt]\+\d+$', tok):
        return 'T+x'
    if re.match(r'^(?:今天|今日|明天|明日)?\+\d+$', tok):
        return '+x'
    if re.match(r'^(?:今天|今日|明天|明日|\d{4}[-/.]\d{1,2}[-/.]\d{1,2}|\d{1,2}\.\d{1,2}(?:交易所)?|\d{1,2}月\d{1,2}日(?:交易所)?)$', tok):
        return '纯日期'
    return '其他'


def resolve_delivery_date(settlement_raw: str | None, message_time: str | None = None) -> dict | None:
    """将清算交割表达式（如 '12.10'、'12.23+0'、'12.23+1'、'12月16日+0'、'12.03交易所'、'T+0'、'+0'、'明天+0'）换算为标准交割日期与清算形式。"""
    if not settlement_raw:
        return None
    raw_clean = re.sub(r'\s+', '', str(settlement_raw)).strip()
    tok = re.sub(r'^(?:交割|清算|结算)[:：]?', '', raw_clean)
    if not tok:
        return None
    ref_date, ref_year = _parse_ref_date_and_year(message_time)
    s_form = classify_settlement_form(tok)

    ymd_m = re.match(r'^(\d{4})[-/.](1[0-2]|0?[1-9])[-/.](3[01]|[12]\d|0?[1-9])(?:\+(\d{1,3}))?$', tok)
    if ymd_m:
        yr, month, day = int(ymd_m.group(1)), int(ymd_m.group(2)), int(ymd_m.group(3))
        offset_days = int(ymd_m.group(4)) if ymd_m.group(4) is not None else 0
        if not (0 <= offset_days <= 366):
            return None
        try:
            trade_dt = date(yr, month, day)
        except ValueError:
            return None
        delivery_dt = trade_dt + timedelta(days=offset_days)
        return {
            'settlement_raw': tok,
            'settlement_form': s_form,
            'settlement_date_short': f'{delivery_dt.month}.{delivery_dt.day:02d}',
            'settlement_date_display': f'{delivery_dt.month}月{delivery_dt.day}日',
            'clearing_offset_days': offset_days,
            'delivery_date': delivery_dt.isoformat(),
            'delivery_date_cn': f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日',
            'delivery_date_full_cn': f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日',
        }

    md_m = re.match(
        r'^(?:(1[0-2]|0?[1-9])[./](3[01]|[12]\d|0?[1-9])|(1[0-2]|0?[1-9])月(3[01]|[12]\d|0?[1-9])(?:[日号]|(?=\+)))(?:\+(\d{1,3})|交易所)?$',
        re.sub(r'^(\d{1,2})(\d{2})(?=\+)', r'\1.\2', tok) if re.fullmatch(_SETTLEMENT_MMDD, tok) else tok,
    )
    if md_m:
        month = int(md_m.group(1) or md_m.group(3))
        day = int(md_m.group(2) or md_m.group(4))
        offset_days = int(md_m.group(5)) if md_m.group(5) is not None else 0
        if not (0 <= offset_days <= 366):
            return None
        target_year = ref_year
        if ref_date is not None:
            if ref_date.month >= 11 and month <= 2:
                target_year = ref_year + 1
            elif ref_date.month <= 2 and month >= 11:
                target_year = ref_year - 1
        try:
            trade_dt = date(target_year, month, day)
        except ValueError:
            return None
        delivery_dt = trade_dt + timedelta(days=offset_days)
        rel_prefix = '当年' if delivery_dt.year == ref_year else ('次年' if delivery_dt.year == ref_year + 1 else f'{delivery_dt.year}年')
        rel_cn = (
            f'{rel_prefix}{delivery_dt.month}月{delivery_dt.day}日'
            if rel_prefix in ('当年', '次年')
            else f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日'
        )
        return {
            'settlement_raw': tok,
            'settlement_form': s_form,
            'settlement_date_short': f'{delivery_dt.month}.{delivery_dt.day:02d}',
            'settlement_date_display': f'{delivery_dt.month}月{delivery_dt.day}日',
            'clearing_offset_days': offset_days,
            'delivery_date': delivery_dt.isoformat(),
            'delivery_date_cn': rel_cn,
            'delivery_date_full_cn': f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日',
        }

    plain = tok in ('今天','今日','明天','明日','后天','后日')
    rel_m = re.match(r'^(今天|今日|明天|明日|后天|后日|[Tt])?\+(\d{1,3})$', tok+'+0' if plain else tok)
    if rel_m:
        head = (rel_m.group(1) or '').replace('今日', '今天').replace('明日', '明天').upper()
        base_shift = 2 if head in ('后天','后日') else (1 if head == '明天' else 0)
        norm_tok = tok.replace('今日', '今天').replace('明日', '明天')
        offset_days = int(rel_m.group(2))
        if not (0 <= offset_days <= 366):
            return None
        delivery_dt = ref_date + timedelta(days=base_shift + offset_days)
        rel_prefix = '当年' if delivery_dt.year == ref_year else ('次年' if delivery_dt.year == ref_year + 1 else f'{delivery_dt.year}年')
        rel_cn = (
            f'{rel_prefix}{delivery_dt.month}月{delivery_dt.day}日'
            if rel_prefix in ('当年', '次年')
            else f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日'
        )
        return {
            'settlement_raw': norm_tok,
            'settlement_form': s_form,
            'settlement_date_short': f'{delivery_dt.month}.{delivery_dt.day:02d}',
            'settlement_date_display': f'{delivery_dt.month}月{delivery_dt.day}日',
            'clearing_offset_days': None if plain else offset_days,
            'delivery_date': delivery_dt.isoformat(),
            'delivery_date_cn': rel_cn,
            'delivery_date_full_cn': f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日',
        }
    return None


def enrich_delivery_date_fields(fields: dict, message_time: str | None = None) -> dict:
    """根据 fields['settlement_raw'] 或 fields['clearing_time'] 补齐 delivery_date / settlement_form / settlement_date_short。"""
    if not isinstance(fields, dict):
        return fields
    s_raw = fields.get('settlement_raw') or fields.get('clearing_time')
    info = resolve_delivery_date(s_raw, message_time)
    if info:
        fields['delivery_date'] = info['delivery_date']
        fields['delivery_date_cn'] = info['delivery_date_cn']
        fields['delivery_date_full_cn'] = info['delivery_date_full_cn']
        fields['settlement_form'] = info.get('settlement_form')
        fields['settlement_date_short'] = info.get('settlement_date_short')
        fields['settlement_date_display'] = info.get('settlement_date_display')
    else:
        if 'delivery_date' not in fields:
            fields['delivery_date'] = None
            fields['delivery_date_cn'] = None
            fields['delivery_date_full_cn'] = None
        if s_raw and not fields.get('settlement_form'):
            fields['settlement_form'] = classify_settlement_form(str(s_raw))
    return fields


def classify_bond_category(bond_name: str | None, bond_code: str | None = None) -> str:
    name = bond_name or ''
    code = bond_code or ''
    if any(k in name for k in ('永续', '二级', '二永', 'TLAC', '资本补充')) or re.search(r'Y\d+$', name):
        if any(k in name for k in ('农行', '工行', '建行', '中行', '交行', '邮储', '招行', '招商银行', '兴业', '光大银行', '民生银行', '平安银行', '徽商银行', '江苏银行', '杭州银行', '广州农商', '青岛农商', '顺德农商', '厦门国际', '洛阳银行', '重庆银行', '农业银行', '工商银行', '建设银行', '中国银行')):
            return '二永'
        if '二级' in name or '永续债' in name:
            return '二永'
    if 'CD' in name.upper() or '存单' in name or code.startswith('112'):
        return 'CD'
    if 'MTN' in name.upper() or code.startswith('102'):
        return 'MTN'
    if 'PPN' in name.upper() or code.startswith('032'):
        return 'PPN'
    if 'SCP' in name.upper() or code.startswith('012'):
        return 'SCP'
    return 'CREDIT'


def _extract_broker(text: str) -> str | None:
    m = re.search(r'【(国利|平安|上田|信唐|利顺|国际|中诚)】', text)
    if m:
        return m.group(1)
    for b in BROKER_NAMES:
        if re.search(r'(?:^|\s)' + re.escape(b) + r'(?:\s|$)', text):
            return b
    return None


def _clean_party_institution(raw: str | None) -> str | None:
    if not raw:
        return None
    s = re.sub(r'\s+净价.*$', '', raw).strip()
    # 剥离尾随经纪人/代理联系方式及做市商备注如 ",固收 山西证券（代理） 苏子婷(3007984368)"、"做市申港证券"
    s = re.sub(r'[,，]\s*固收.*$', '', s).strip()
    s = re.sub(r'\s+做市\S+.*$', '', s).strip()
    s = re.sub(r'\s+\S+\(\d{6,12}\).*$', '', s).strip()
    return s or None


def _our_institution_tier(name: str | None, profile: dict | None = None) -> int:
    """分级判定买/卖方本方归属优先级（统一委托 huaxia.identity.classify_institution_tier）：
    - 0：明确外部机构（同业理财、外部同名近邻、券商/银行/基金/保险/资管、裸外部信托或独立『华夏』）
    - 2：强本方标识（本方机构别名、本方产品前缀、配置户名；仅开启脱敏兼容时含测试占位词）
    - 1：未命中外部排除的本方受托系列产品（如『中诚信托汇鑫69号』）
    """
    return classify_institution_tier(name, profile=profile, clean_fn=_clean_party_institution)


def _is_our_institution_name(name: str | None, profile: dict | None = None) -> bool:
    """判定成交单买/卖方是否为本方（委托统一本方身份配置，排除外部同名机构/同业理财/券商/基金/裸信托）。"""
    return _our_institution_tier(name, profile=profile) > 0


def _resolve_deal_counterparty(
    seller_raw: str | None,
    buyer_raw: str | None,
    our_dir: str | None,
    broker_raw: str | None = None,
    *,
    profile: dict | None = None,
) -> str | None:
    seller = _clean_party_institution(seller_raw)
    buyer = _clean_party_institution(buyer_raw)
    s_tier = _our_institution_tier(seller, profile=profile)
    b_tier = _our_institution_tier(buyer, profile=profile)
    if our_dir == 'bid' and seller and (s_tier == 0 or s_tier < b_tier):
        return seller
    if our_dir == 'ofr' and buyer and (b_tier == 0 or b_tier < s_tier):
        return buyer
    if seller and s_tier == 0:
        return seller
    if buyer and b_tier == 0:
        return buyer
    return broker_raw


_DEAL_TKN_GVN_RE = re.compile(
    r'(?<![0-9A-Za-z\u4e00-\u9fff])([^\s,，:：;；/]+)\s+(tkn|taken|gvn|given)\s+([^\s,，:：;；/]+)(?![A-Za-z])',
    re.I,
)
_DEAL_TKN_GVN_STOP_RE = re.compile(
    r'^(?:\d|有人|别人|市场|外面|外围|同业|可以|直接|准备|想|别|不|没|未|非|不要|不能|无法|如果|要是|行权|到期|净价|全价|估值|中债|中证|票面|久期|发行|余额|清算|交割|单券汇总)'
)


def _is_valid_deal_party_token(tok: str) -> bool:
    s = str(tok or '').strip()
    if not s:
        return False
    if s == '【】':
        return True
    if len(s) < 2 or _DEAL_TKN_GVN_STOP_RE.search(s):
        return False
    return bool(re.search(r'[\u4e00-\u9fff]{2,}', s))


def _match_tkn_gvn_parties(line: str):
    for m in _DEAL_TKN_GVN_RE.finditer(line or ''):
        p1, verb, p2 = m.group(1).strip(), m.group(2).lower(), m.group(3).strip()
        if _is_valid_deal_party_token(p1) and _is_valid_deal_party_token(p2):
            return m, p1, verb, p2
    return None


_TICKET_PART = rf'(?:-\s*)?{AMOUNT_NUMBER_PATTERN}(?:\s*{AMOUNT_UNIT_PATTERN})?\*?'
_TICKET_QUANTITY = re.compile(rf'(?<![0-9A-Za-z.]){_TICKET_PART}(?:(?:\s*[+/])+\s*{_TICKET_PART})*(?![A-Za-z0-9.%])', re.I)
_TICKET_CODE = re.compile(r'(?<![\dA-Za-z.])\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?(?![\dA-Za-z.])', re.I)
_TICKET_SETTLEMENTS = re.compile(
    rf'(?:{SETTLEMENT_TOKEN_RE.pattern})(?:\s*/\s*(?:{SETTLEMENT_TOKEN_RE.pattern}))?'
)
_TICKET_TRADE_DATE = re.compile(r'^\s*(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\s*(?:交易|成交)')
_TICKET_TENOR = re.compile(rf'{TENOR_TOKEN_RE.pattern}|(?<![0-9A-Za-z.])\d+(?:\.\d+)?\s*\+\s*NY?(?![A-Za-z0-9])')
# 空格、制表符也可分隔标签和主体，不能跨行把下一条消息当成该侧户名。
_TICKET_PARTY_LABEL = re.compile(r'(卖出方|买入方|卖方|买方)(?:[ \t]*[:：][ \t]*|[ \t]+(?=[^\s:：]))')
_TICKET_CONFIRM_HEADING = re.compile(r'\s*[【\[]?(?:交易|成交)确认(?:单)?[】\]]?[\s:：。!]*')
_TICKET_ACCOUNT_LABEL = re.compile(r'(?:^|[,，;；、\s])(?:产品(?:名(?:称)?|户名)?|户名|账户(?:名称|名)?)\s*[:：]\s*')
_TRANSFER_ACCOUNT_LABEL = re.compile(
    r'(?:^|[,，;；、+＋\s])(?P<pside>卖方|卖出方|买方|买入方|本方|我方|对方|对手方?)?(?:的)?'
    r'(?:产品(?:名(?:称)?|户名)?|户名|账户(?:名称|名)?)\s*[:：]\s*'
)
_TICKET_NUMBERED_HEADING = re.compile(
    r'^\s*[(【\[]\s*\d{1,3}(?!\d|万|亿|元|年|天|月|号|期|净价|全价|行权|到期)[\u4e00-\u9fff]{1,12}[)】\]]\s*'
)
_TICKET_SEAT = r'(?:[Zz](?:\d{4,10}|[Xx]{3,12})|[A-Z]{2,5}\d{3,10})'
_TICKET_CONTACT_LABEL = r'(?:询价留痕人?|留痕人?|联系人|交易员|经办人)'
_TICKET_CONTACT_SUFFIX = (
    rf'(?:(?:[ \t,]+(?:[【\[(][ \t]*)?|[【\[(][ \t]*)?{_TICKET_CONTACT_LABEL}(?:姓名)?'
    r'(?:[:：][ \t]*(?:[【\[(][ \t]*)?|[ \t]+(?:[:：][ \t]*)?(?:[【\[(][ \t]*)?|[【\[(][ \t]*)?'
    r'[a-zA-Z\u4e00-\u9fff·]{2,24}[】\])]*'
    r'(?:[ \t,]*QT号?(?:[:：][ \t]*|[ \t]+(?:[:：][ \t]*)?)?\d{4,20})?)'
)
_TICKET_TRANSFER = re.compile(
    rf'(?<![^\s,;:、])([^\s,;:、]{{1,125}}?(?:\s+{_TICKET_SEAT})?){_TICKET_CONTACT_SUFFIX}?\s*'
    r'(卖出给|出给|出\(给\)|卖给|买自|(?<=\s)出(?=\s)|(?<![A-Za-z])to(?![A-Za-z]))\s*([^\s,;:、]+)', re.I,
)
_TICKET_TRAILING_PRICE_VOLUME = re.compile(
    rf'^\s+(?P<price>\d{{1,3}}\.\d+)\s+(?P<amount>{_TICKET_PART})(?=[\s,;]|$)', re.I,
)
_TICKET_NEGATIVE = re.compile(
    r'(?:尚|还|暂|暂时)?(?:未|没(?:有)?)(?:确认|敲定)|(?:帮忙|帮我|麻烦|请)(?:给|报|发)?报价|'
    r'未成交|没(?:有)?成交|[不别勿](?:再|要|算|是)?成交|成交不了|作废|撤销|撤回|撤单|取消|'
    r'(?:^|[\s,:;。]|成交|交易)(?:暂缓|待确认|待定)|'
    r'不(?:变更|修改|改|更正)|没(?:有)?(?:改|更正)|无需(?:改|更正)|不要(?:改|更正)|'
    r'如果|要是|假如|假设|假定|倘若|万一|除非|只要|一旦|前提|的话|(?:^|[\s,;。])若|'
    r'能否|是否|可以吗|行不行|吗(?=[\s,;。!~]|$)|[?？]|(?:请|能|能否)(?:给|发)?报价|询价(?!留痕)|意向|'
    r'市场(?:报价|行情|参考)|仅供参考|模拟交易|拟成交|预成交|报价参考|'
    r'(?:请|麻烦|烦请|帮|需要|待)[^。!\n]{0,16}(?:补(?:充|齐)?|填(?:写)?)(?:一下|下)?(?:交易|成交)?要素|'
    r'(?:请求|请发|申请)(?:交易|成交)?(?:信息|要素)|(?:补充|补齐)(?:交易|成交)?要素'
)
_TICKET_AGREEMENT = re.compile(
    r'约定(?:编号|号)[ \t]*[:：]?[ \t]*[【\[(（]?[ \t]*'
    r'(?!(?:QT|qt)(?:号|\d|\b))(?![Zz]\d{4,10}(?![A-Za-z0-9_-]))'
    r'(?!\d{6,9}\.(?:IB|SH|SZ|BJ|ib|sh|sz|bj)\b)(?!\d{1,2}\.\d{1,2})'
    r'([A-Za-z0-9][A-Za-z0-9_-]*)(?![A-Za-z0-9_-]|\.[0-9A-Za-z])',
)
_TICKET_META = re.compile(
    r'(?:约定编号|约定号|交易编号|成交编号|成交单号|协议号|报价编号|合同号|席位号?|QT号?)[ \t]*[:：]?[ \t]*[【\[(（]?[ \t]*[A-Za-z0-9_-]+(?![A-Za-z0-9_-]|\.[0-9A-Za-z])[ \t]*[】\])）]?',
    re.I,
)
_TICKET_AMEND_PAIR = re.compile(
    r'(?<![\dA-Za-z.])(?:(?P<name>' + BOND_NAME_QUOTE_RE.pattern +
    r')(?:\s*\(\s*(?P<name_code>\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?)\s*\))?|'
    r'(?P<code>\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?))\s+'
    rf'(?P<vol>\d+(?:\.\d+)?\s*{_BOOK_UNIT}|\d{{3,6}})(?![\dA-Za-z.%])', re.I,
)


def _ticket_party(raw: str) -> str:
    """只取交易主体。席位、留痕人员、约定编号以及由谁发请求都不属于产品名。"""
    piece = re.split(
        rf'[,，;；、\n]|席位号?|{_TICKET_CONTACT_LABEL}|QT号?\s*[:：]?\s*\d|'
        r'约定(?:编号|号)|(?:\s+|(?<=号))发\S{0,15}请求|(?:净价|全价)\s*\d',
        raw, maxsplit=1,
    )[0].strip(' 。~')
    # 只移除主体之后的席位，名称内部的字母、数字和层级是产品身份的一部分。
    seat = re.search(
        rf'(?:[（(【\[]\s*{_TICKET_SEAT}\s*[）)】\]]|(?:^|\s+|(?<=[号\d)）】\]])){_TICKET_SEAT}'
        rf'|(?<=[\u4e00-\u9fff])[Zz](?:\d{{4,10}}|[Xx]{{3,12}}))'
        r'(?:\s*[(（【\[][\u4e00-\u9fff·]{2,12}[）)】\]]|\s+[\u4e00-\u9fff·]{2,4})?$', piece,
    )
    if seat:
        piece = piece[:seat.start()].strip()
    if re.fullmatch(r'(?:【】|\[\])+', piece):
        return '【】'
    piece = piece.rstrip('([【 ')
    if piece.startswith('【') and piece.endswith('】') and len(piece) > 2:
        piece = piece[1:-1]
    return _clean_party_institution(piece) or ''


def _ticket_party_matches(name: str | None, institution: str | None) -> bool:
    if not name or not institution:
        return False
    party = re.sub(r'\s+', '', name)
    inst = re.sub(r'\s+', '', str(institution))
    if not party or len(inst) < 2:
        return False
    if party == inst:
        return True
    company = re.sub(r'(?:股份有限公司|有限责任公司|有限公司)$', '', inst)
    if (company.endswith(('证券', '基金', '信托', '理财', '资产管理', '资管'))
            and party.startswith(company) and re.search(r'\d+号|计划|产品|组合|专户', party[len(company):])):
        return True
    # 只消解常见机构尾缀，不把裸银行与其理财子公司相认。
    short, long = sorted((party, inst), key=len)
    if len(short) < 2 or not long.startswith(short):
        return False
    tail = long[len(short):]
    if re.fullmatch(r'(?:证券|基金管理)?(?:股份有限公司|有限责任公司|有限公司)?', tail):
        return True
    return short.endswith(('基金', '资产', '信托', '资本')) and bool(
        re.fullmatch(r'管理(?:股份有限公司|有限责任公司|有限公司)?', tail)
    )


def _ticket_contacts(line: str, profile: dict | None) -> set[str]:
    """只接纳明确位于一侧的联系人。账户子串、抬头称呼和代发请求人均不能确定交易方向。"""
    if not profile or not profile.get('own_traders'):
        return set()
    labels = list(_TICKET_PARTY_LABEL.finditer(line))
    segments = []
    for i, label in enumerate(labels):
        end = labels[i + 1].start() if i + 1 < len(labels) else len(line)
        segments.append((label[1][0], line[label.end():end]))
    if not labels and (trade := _TICKET_TRANSFER.search(line)):
        left, right = ('买', '卖') if trade[2] == '买自' else ('卖', '买')
        segments = [(left, line[trade.start(1):trade.start(2)]), (right, line[trade.start(3):])]
    sides = set()
    for side, part in segments:
        part = re.split(
            r'发\S{0,18}请求|约定(?:编号|号)|[【\[(（]?(?:中介|经纪商?|代发|转发|代理)(?:方|人|的)?',
            part, maxsplit=1,
        )[0]
        for m in re.finditer(
            rf'{_TICKET_CONTACT_LABEL}(?:姓名)?\s*[:：]?\s*[【\[(]?'
            r'([a-zA-Z\u4e00-\u9fff·]{2,32}?)(?=$|[\s,;、。】\])(（]|QT号?\s*[:：]?\s*\d)'
            rf'|(?:[,;、]|\s)\s*(?!{_TICKET_CONTACT_LABEL})([a-zA-Z\u4e00-\u9fff·]{{2,32}})\s*[,;、]?\s*(?=QT号?\s*[:：]?\s*\d)',
            part, re.I,
        ):
            if is_own_trader_name(m[1] or m[2], profile):
                sides.add(side)
    return sides


def _ticket_direction(seller, buyer, profile, counterparty_institution, our_institution, *, line='', evidence=None):
    # 只有能够落到买方或卖方的身份才参与表决。明确证据彼此冲突时禁止用历史方向覆盖。
    votes = set()
    for name, selling_side in ((counterparty_institution, 'bid'), (our_institution, 'ofr')):
        s_match = _ticket_party_matches(seller, name)
        b_match = _ticket_party_matches(buyer, name)
        if s_match != b_match:
            votes.add(selling_side if s_match else ('bid' if selling_side == 'ofr' else 'ofr'))
    for party, direction in ((seller, 'ofr'), (buyer, 'bid')):
        if matches_own_org_alias(party, profile) or party and party in ((profile or {}).get('own_account_names') or ()):
            votes.add(direction)
    contacts = _ticket_contacts(line, profile)
    votes.update('bid' if side == '买' else 'ofr' for side in contacts)
    if len(votes) > 1:
        if evidence is not None:
            evidence['direction_conflict'] = True
        return None
    if votes:
        return next(iter(votes))
    buyer_tier = _our_institution_tier(buyer, profile=profile)
    seller_tier = _our_institution_tier(seller, profile=profile)
    if buyer_tier != seller_tier:
        return 'bid' if buyer_tier > seller_tier else 'ofr'
    return None


def _resolve_transfer_label_roles(
    labels: list,
    text: str,
    *,
    end_limit: int | None = None,
    right_side: str = '买',
    message_direction: str | None = None,
    identity_profile: dict | None = None,
    parties: tuple[str | None, str | None] = (None, None),
) -> list[tuple[re.Match, int, str, str]]:
    """按发言人视角解析转让单右侧标签归属：收件时我方/本方归对手、对方归我方；
    若仅本方/我方命中本方品牌（对方未命中）或单侧对方产品且转让主段已显式带本方产品，则按经纪商/本方模板视角保留。"""
    limit = len(text) if end_limit is None else end_limit
    entries: list[tuple[re.Match, int, str, str]] = []
    for index, prod_m in enumerate(labels):
        end = labels[index + 1].start() if index + 1 < len(labels) else limit
        acct = _ticket_party(text[prod_m.end():end].rstrip(' +＋'))
        if acct and acct not in ('【】', '待定', '待补'):
            entries.append((prod_m, end, prod_m.group('pside') or '', acct))
    if not entries:
        return []
    flip_relative = False
    if message_direction == 'received':
        self_accts = [acct for _, _, ps, acct in entries if ps in ('本方', '我方')]
        peer_accts = [acct for _, _, ps, acct in entries if ps.startswith('对')]
        self_own = any(classify_institution_tier(a, identity_profile) >= 1 for a in self_accts)
        peer_own = any(classify_institution_tier(a, identity_profile) >= 1 for a in peer_accts)
        # 仅出现对方产品标签、且转让双方已显式携带本方产品时，按经纪商回单视角归属对方。
        only_peer_broker = bool(
            peer_accts and not self_accts and not peer_own
            and any(
                classify_institution_tier(p, identity_profile) >= 1
                and re.search(r'\d+\s*号|产品|专户|计划', p or '')
                for p in parties if p
            )
        )
        our_template_view = bool((self_own and not peer_own) or only_peer_broker)
        flip_relative = not our_template_view
    resolved: list[tuple[re.Match, int, str, str]] = []
    for prod_m, end, pside, acct in entries:
        if not pside:
            target_side = right_side
        elif pside[0] in ('买', '卖'):
            target_side = pside[0]
        elif pside in ('本方', '我方'):
            target_side = '对' if flip_relative else '本'
        elif pside.startswith('对'):
            target_side = '本' if flip_relative else '对'
        else:
            target_side = pside[0]
        resolved.append((prod_m, end, target_side, acct))
    return resolved


def _ticket_parties(
    line: str,
    accounts: dict | None = None,
    *,
    message_direction: str | None = None,
    identity_profile: dict | None = None,
):
    """返回卖方、买方和去除双方后的价量段。"""
    labels = list(_TICKET_PARTY_LABEL.finditer(line))
    if labels:
        parties = {}
        for i, label in enumerate(labels):
            end = labels[i + 1].start() if i + 1 < len(labels) else len(line)
            side = label[1][0]
            part = line[label.end():end]
            product = _TICKET_ACCOUNT_LABEL.search(part)
            if product:
                account = _ticket_party(part[product.end():])
                if accounts is not None and account and account not in ('【】', '待定', '待补'):
                    accounts[side] = account
                part = part[:product.start()]
            parties[side] = _ticket_party(part)
        if parties.get('卖') and parties.get('买'):
            head = line[:labels[0].start()]
            if _TICKET_TRANSFER.search(head):
                _, _, head = _ticket_parties(head)
            return parties['卖'], parties['买'], head
    request = re.search(r'([^\s,;]+?)\s*\((买入|卖出)\)\s*发【?请求】?报价给\s*([^\s,;]+?)\s*\((买入|卖出)\)', line)
    if request and request[2] != request[4]:
        left, right = _ticket_party(request[1]), _ticket_party(request[3])
        seller, buyer = (left, right) if request[2] == '卖出' else (right, left)
        return seller, buyer, line[:request.start()]
    transfer = _TICKET_TRANSFER.search(line)
    if transfer:
        head = line[:transfer.start()]
        tail = line[transfer.end():]
        left, right = _ticket_party(transfer[1]), _ticket_party(transfer[3])
        if transfer[2] == '出':
            # “出”还可以是普通报价或询量谓语。左右两端都必须是可识别的独立交易主体。
            if any(not _is_valid_deal_party_token(p) or re.search(
                r'^(?:能否|是否|还能|还可|多少|几|一些|一点|今天|明天|后天|现在|打算|考虑|计划|'
                r'需要|要不|怎么|这边|那边|这个|对方|我方|本方|我们|你们|一笔|有无|继续|再出)|[?？]', p,
            ) for p in (left, right)):
                return None, None, line
        # 制表明细有两种写法。价量可在双方之后，也可在转让双方各写一次成交价。
        # 后者必须同价；否则不能随意选择一边作成交价。
        post = _TICKET_TRAILING_PRICE_VOLUME.match(tail)
        if post:
            if re.fullmatch(r'\d{1,3}\.\d+', left):
                party = re.search(r'([^\s,;:、]+)\s+$', head)
                if not party or float(left) != float(post['price']):
                    return None, None, line
                left = _ticket_party(party[1])
                head = head[:party.start()]
            if not all(re.search(r'[\u4e00-\u9fff]', p) for p in (left, right)):
                return None, None, line
            head += ' ' + post[0]
        else:
            suffix = re.match(r'^\s+([^\s,;:、]{1,35}\d+号)\b', tail)
            if suffix and not re.match(r'约定|席位|QT|请求|报价|发', suffix[1], re.I):
                right += suffix[0]
        if left and right and not any(re.fullmatch(r'[\d.+-]+', p) for p in (left, right)):
            seller, buyer = (right, left) if transfer[2] == '买自' else (left, right)
            if accounts is not None:
                right_side = '卖' if transfer[2] == '买自' else '买'
                right_tail = line[transfer.end():].split('\n', 1)[0]
                labels = list(_TRANSFER_ACCOUNT_LABEL.finditer(right_tail))
                for _, _, target_side, acct in _resolve_transfer_label_roles(
                    labels,
                    right_tail,
                    right_side=right_side,
                    message_direction=message_direction,
                    identity_profile=identity_profile,
                    parties=(left, right),
                ):
                    accounts[target_side] = acct
            # 席位、QT 号和请求编号留在对手段，只带回明确的后置净全价、清算。
            tail = line[transfer.start(3):]
            cash_terms = [m[0] for m in _SPOT_MARKED_CASH_RE.finditer(tail)]
            settle_terms = [m[0] for m in _TICKET_SETTLEMENTS.finditer(tail)]
            return seller, buyer, ' '.join([head, *cash_terms, *settle_terms])
    hit = _match_tkn_gvn_parties(line)
    if hit:
        span, first, verb, second = hit
        seller, buyer = (second, first) if verb in ('tkn', 'taken') else (first, second)
        return _ticket_party(seller), _ticket_party(buyer), line[:span.start()] + ' ' + line[span.end():]
    return None, None, line


def _ticket_short_amendments(line: str) -> list[dict] | None:
    """非短量指令返回 None。含冲突时返回空列表，整行拦截，不截取可执行的半句。"""
    if not re.search(r'更正|修改|改量|修正', line) or not re.search(r'成交|交易', line):
        return None
    if re.search(r'报价|询价|市场|统计|成交量', line) or _TICKET_NEGATIVE.search(line):
        return None
    pairs = list(_TICKET_AMEND_PAIR.finditer(line))
    if len(pairs) < 2:
        return None
    other = _TICKET_AMEND_PAIR.sub(' ', line)
    if re.search(r'改价|改券|更换|方向|买入|卖出|反向|反了|净价|全价|收益率|行权|到期|产品|户名|对手|清算|'
                 r'(?<![a-z])(?:bid|ofr|tkn|gvn|done)(?![a-z])|[\d%]|改(?:买|卖|出|收)', other, re.I):
        return []
    seen = set()
    out = []
    for m in pairs:
        code_token = m['code'] or m['name_code']
        code, market = split_code_market(code_token) if code_token else (None, None)
        identity = {x.upper() for x in (code, m['name']) if x}
        if not identity or not seen.isdisjoint(identity):
            return []
        seen.update(identity)
        volume = parse_single_volume(m['vol'])
        if not volume or re.match(r'\s*[/+%-]', line[m.end():]):
            return []
        out.append({
            'amend_only': True, 'confirmation_stage': 'broker_ticket',
            'bond_code': code, 'market': market, 'bond_name': m['name'],
            'volume_wan': volume, 'leg_no': len(out) + 1, 'evidence_text': m[0].strip(),
        })
    return out


def _ticket_settlement(head: str) -> str | None:
    dates = list(SETTLEMENT_DATE_TOKEN_RE.finditer(head))
    if not dates:
        match = SETTLEMENT_TOKEN_RE.search(head)
        return re.sub(r'\s+', '', match[0]).replace('今日', '今天').replace('明日', '明天').upper() if match else None
    raw = re.sub(r'\s+', '', dates[0][0])
    if '+' not in raw:
        speed = re.match(r'[\s,;]*[Tt]?\s*\+\s*(\d)', head[dates[0].end():])
        if speed:
            raw += '+' + speed[1]
    if len(dates) > 1 and raw.endswith('+1') and dates[1][0].endswith('+0'):
        if head[dates[0].end():dates[1].start()].strip() == '/':
            raw = re.sub(r'\s+', '', dates[1][0])
    return raw


def _ticket_negative_in_row(text: str, start: int, end: int) -> bool:
    """结构单据也须保留同一行的条件、否定和撤销信息。"""
    left = text.rfind('\n', 0, start) + 1
    right = text.find('\n', end)
    row = text[left:right if right >= 0 else None]
    return bool(_TICKET_NEGATIVE.search(row) or row.lstrip().startswith('[withdraw msg]'))


def _ticket_bond_name(head: str) -> str | None:
    first = next(_bond_name_matches(head), None)
    return first[0] if first else None


def _ticket_price_volume(terms: str, *, size_parts=None):
    """两种价量次序共用一条路径。先隔离现金价，再提取收益率，最后还原完整数量表达式。"""
    terms = chinese_amount_view(terms)
    if re.search(rf'\d\s*(?:%|{AMOUNT_UNIT_PATTERN})?\s*(?:至|~|～|—|–|-|或|/)\s*\d', terms, re.I):
        return None
    # 千分位只在完整数量位解释，先去逗号会把带小数的多组金额截成两个字段。
    terms = re.sub(r'(?<![.\d])\d{1,2}\s*(?:天|日|月|年)(?![期债])', ' ', terms)
    marks = {}
    for m in _SPOT_MARKED_CASH_RE.finditer(terms):
        mark = m['before'] or m['after']
        num = float(m['num'] or m['val'])
        if mark in marks and marks[mark] != num:
            return None
        marks[mark] = num
    terms = _SPOT_MARKED_CASH_RE.sub(' ', terms)
    # 单价带元但未标价型。金额、面值或大额元数仍按数量解释。
    def unlabelled(match):
        if re.search(r'(?:面值|金额|数量|报量)\s*[:：]?\s*$', terms[max(0, match.start()-8):match.start()]):
            return match[0]
        number = float(match[1])
        if not 0 < number < 1000:
            return match[0]
        if marks and marks.get('净价') != number:
            return '冲突现金价'
        marks['净价'] = number
        return ' '
    terms = re.sub(r'(?<![0-9.])(?<!\d,)(\d{1,3}(?:\.\d+)?)\s*元(?![万亿])', unlabelled, terms)
    if re.search(r'冲突现金价|净价|全价|USD|HKD|美元|港元|[$€]', terms, re.I):
        return None
    # 加总末项和千分位中的小数也属于数量，不能在下方作为另一个收益率。
    sized = []
    for token in _TICKET_QUANTITY.finditer(terms):
        raw = token[0]
        if not re.search(r'[+,]|' + AMOUNT_UNIT_PATTERN, raw, re.I):
            continue
        quantity, parts = parse_volume_expr(raw)
        # “面值3000万,2.18%”有明确的单位终止符；千分组只存在于同一个无单位数字内部。
        suffix = terms[token.end():]
        separate_rate = (re.search(AMOUNT_UNIT_PATTERN + r'\s*$', raw, re.I)
                         and re.match(r',\d{1,2}(?:\.\d+)?\s*(?:%|行权|到期)', suffix))
        if (not quantity or re.search(r'\d,\s*$', terms[:token.start()])
                or (not separate_rate and re.match(r'(?:,\d|\s*[+/—~至]|-\s*\d)', suffix))):
            return None
        sized.append((raw, quantity, None))
        terms = terms[:token.start()] + ' ' * len(raw) + terms[token.end():]
    # 无百分号且未标价型的小数须在收益率取值区间。单位、期限、价格后缀不可被切开。
    rates = re.finditer(
        rf'(?<![\dA-Za-z.+-])(?:(?:行权|到期|收益率)\s*)?(\d{{1,2}}(?:\.\d+)?)(?![\d.]|\s*(?:{_BOOK_UNIT}|\+))'
        r'(?:\s*%\s*|\s*)(?:行权|到期)?(?![A-Za-z])', terms, re.I,
    )
    eligible = [m for m in rates if 0 < float(m[1]) <= 15]
    if len({float(m[1]) for m in eligible}) > 1:
        return None
    rate = next((m for m in eligible if re.search(r'[.%]|行权|到期|收益率', m[0])), eligible[0] if eligible else None)
    y = float(rate[1]) if rate else None
    if y is not None:
        terms = terms[:rate.start()] + ' ' + terms[rate.end():]
    qty = sized
    for token in _TICKET_QUANTITY.finditer(terms):
        raw = token[0].strip()
        # 有歧义的复合数量不能只取首个数字。
        if '-' in raw or '/' in raw or re.match(r'\s*(?:[+/—~至]|-\s*\d)', terms[token.end():]):
            return None
        if re.search(r'面值|金额|数量|报量', terms[max(0, token.start() - 4):token.start()]):
            cash = None
        elif re.fullmatch(r'\d{2,3}(?:\.\d+)?', raw) and 15 < float(raw) < 1000:
            cash = float(raw)
        else:
            cash = None
        amount, _ = parse_volume_expr(raw)
        if amount or cash:
            qty.append((raw, amount, cash))
    if not marks and len(qty) >= 2:
        # 没写净价、全价时，现金价默认净价。优先选有小数的价格，不将整千量或含单位的量拿作价格。
        candidates = [(i, x) for i, x in enumerate(qty) if x[2] is not None]
        decimals = [(i, x) for i, x in candidates if '.' in x[0]]
        preferred = decimals or [(i, x) for i, x in candidates if 50 <= x[2] <= 200] or candidates
        if len(preferred) == 1:
            idx, x = preferred[0]
            marks['净价'] = x[2]
            qty.pop(idx)
    if (not marks and y is None) or len(qty) != 1 or not qty[0][1]:
        return None
    if size_parts is not None and '+' in qty[0][0]:
        size_parts.extend(parse_volume_expr(qty[0][0])[1])
    return y, marks.get('净价'), marks.get('全价'), qty[0][1]


def _ticket_boundaries(text: str) -> str:
    """两边都有各自的券与转让关系才切一刀。等宽替换使状态层仍可按原文偏移处理。"""
    chars = list(text)
    for line in re.finditer(r'[^\n]+', text):
        part = line[0]
        transfers = list(_TICKET_TRANSFER.finditer(part))
        if len(transfers) < 2:
            continue
        for left, right in zip(transfers, transfers[1:]):
            gap = part[left.end():right.start()]
            # 先找两笔之间的分隔标点。券名前后若已有日期，保留完整日期和期限。
            for split in re.finditer(r'[,;。!、|]|\s+', gap):
                after = gap[split.end():].lstrip()
                if not (_TICKET_CODE.search(after) or _ticket_bond_name(after)):
                    continue
                if not (_TICKET_SETTLEMENTS.match(after) or _TICKET_TENOR.match(after)
                        or _TICKET_CODE.match(after) or BOND_NAME_QUOTE_RE.match(after)
                        or re.match(r'^(?:\(?\d{1,2}\)|\d{1,2}[.、])', after)):
                    continue
                chars[line.start() + left.end() + split.start()] = '\n'
                break
    return ''.join(chars)


def _ticket_has_code(line: str) -> bool:
    """席位、约定号、联系人号码的位数都不能决定是否存在券码。"""
    return bool(_TICKET_CODE.search(_TICKET_META.sub(' ', line)))


def parse_deal_tickets(
    text: str,
    *,
    message_direction: str | None = None,
    identity_profile: dict | None = None,
    counterparty_institution: str | None = None,
    our_institution: str | None = None,
    ticket_issues: list | None = None,
    ticket_positions: list | None = None,
) -> tuple[list[dict], str]:
    """解析正式成交明细、单券汇总成交单及机器人首次/二次确认单，返回 (deals, 剩余未消费文本)。"""
    s = strip_placeholder_noise(norm_spot_text(text))
    deals = []
    positions = []
    consumed_spans = []
    if s.lstrip().startswith('[withdraw msg]'):
        return deals, s

    # 否定、询问和参考报价的标题覆盖其下整组，遇到新的明确成交标题才恢复。
    s = _ticket_boundaries(s)
    lines = list(re.finditer(r'[^\n]+', s))
    excluded = set()
    blocked = False
    pending_request = None
    requests = {}
    for row in lines:
        line = row[0].strip()
        heading = not (_ticket_has_code(line) or BOND_NAME_QUOTE_RE.search(line) or _TICKET_TRANSFER.search(line))
        if heading:
            negatives = list(_TICKET_NEGATIVE.finditer(line))
            if negatives:
                if all('要素' in marker[0] for marker in negatives):
                    pending_request = row.start()
                else:
                    blocked = True
            elif re.search(r'(?:确认成交|成交确认|以下成交|今天的?交易|今日交易|成交明细|正式成交)', line):
                blocked = False
                pending_request = None
        if blocked:
            excluded.add(row.start())
        elif pending_request is not None:
            requests[row.start()] = pending_request

    def excluded_row(offset):
        return (s.rfind('\n', 0, offset) + 1) in excluded

    # 1. 机器人结构化 DONE 确认单：债券代码:xxx 债券名称:xxx 金额:xxx 价格:xxx 交易方向:bid DONE...
    robot_re = re.compile(
        r'(?:（(首次成交确认|二次成交确认)）\s*)?(?:[^\n]*机器人\s*)?'
        r'债券代码\s*[:：]\s*([0-9A-Za-z.]+)\s+债券名称\s*[:：]\s*(\S+)\s+'
        r'金额\s*[:：]\s*(\d+(?:\.\d+)?)\s+(价格|净价|全价)\s*[:：]\s*(\d+(?:\.\d+)?)\s+'
        r'交易方向\s*[:：]\s*(bid|ofr)\s+DONE[^\n]*',
        re.I,
    )
    for m in robot_re.finditer(s):
        if excluded_row(m.start()) or _ticket_negative_in_row(s, m.start(), m.end()):
            consumed_spans.append(m.span())
            continue
        stage_raw, code_tok, bname, vol_raw, price_label, price_raw, side = m.groups()
        price = float(price_raw)
        cash = price_label != '价格' or price > 15
        code, mkt = split_code_market(code_tok)
        stage = 'double_confirm' if stage_raw == '二次成交确认' or '二次确认' in m.group(0) else (
            'first_confirm' if stage_raw == '首次成交确认' or '如要素无误请回复' in m.group(0) else 'robot_confirm'
        )
        side_low = side.lower()
        # 确认单尾部可能带交易对手、清算（「交易对手:兴银理财 清算速度:12.19+0」），有就带上，供确认链比对与补充
        tail = m.group(0)
        cp_m = re.search(r'(?:交易对手|对手方|对手)\s*[:：]\s*([^\s,，;；]+)', tail)
        st_m = re.search(r'(?:清算速度|清算日期|清算|交割日期|交割)\s*[:：]\s*([^\s,，;；]+)', tail)
        robot_cp = cp_m.group(1) if cp_m else None
        robot_settle = st_m.group(1) if st_m else None
        if robot_settle is None:
            bare_st = re.search(r'(?<![\d.])(\d{1,2}\.\d{1,2}\s*\+\s*\d)(?!\d)', tail)
            robot_settle = re.sub(r'\s+', '', bare_st.group(1)) if bare_st else None
        if robot_cp is None:
            party_m = re.search(r'([^\s,，;；:：]+)\s*(?:出给|卖给)\s*([^\s,，;；]+)', tail)
            if party_m:
                robot_cp = _resolve_deal_counterparty(party_m.group(1), party_m.group(2), side_low, profile=identity_profile)
            else:
                buy_m = re.search(r'([^\s,，;；:：]+)\s*买自\s*([^\s,，;；]+)', tail)
                if buy_m:
                    robot_cp = _resolve_deal_counterparty(buy_m.group(2), buy_m.group(1), side_low, profile=identity_profile)
        positions.append(m.start())
        deals.append({
            'confirmation_stage': stage,
            'broker_raw': None,
            'leg_no': None,
            'tenor_raw': None,
            'bond_code': code,
            'market': mkt,
            'bond_name': bname,
            'yield_pct': None if cash else price,
            'exercise_flag': None,
            'is_exercise': None,
            'net_price': price if cash and price_label != '全价' else None,
            **({'full_price': price} if price_label == '全价' else {}),
            'volume_wan': float(vol_raw),
            'settlement_raw': robot_settle,
            'clearing_time': robot_settle,
            'seller_raw': None,
            'buyer_raw': None,
            'counterparty_name': robot_cp,
            'our_direction': side_low,
            'our_direction_cn': '买入(收券)' if side_low == 'bid' else '卖出(出券)',
            'evidence_text': m.group(0).strip(),
        })
        consumed_spans.append((m.start(), m.end()))

    # 2. 单券汇总块：------------单券汇总------------
    if '单券汇总' in s:
        summary_re = re.compile(
            r'(\d{6,9}(?:\.[A-Za-z]{2})?)\s+(\S+)\s+(净价|全价)?\s*(\d+(?:\.\d+)?)(%?)(行权|到期)?\s*(买入|卖出|bid|ofr)\s*(\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)?)(?![A-Za-z0-9])',
            re.I,
        )
        for m in summary_re.finditer(s):
            if excluded_row(m.start()) or _ticket_negative_in_row(s, m.start(), m.end()):
                consumed_spans.append(m.span())
                continue
            token, name, label, price_raw, percent, ex_f, side, vol_raw = m.groups()
            code, mkt = split_code_market(token)
            vol, _ = parse_volume_expr(vol_raw)
            our_d = 'bid' if side.lower() in ('买入', 'bid') else 'ofr'
            price = float(price_raw)
            cash = bool(label) or (not percent and price > 15)
            positions.append(m.start())
            deals.append({
                'confirmation_stage': 'summary_ticket',
                'broker_raw': None,
                'leg_no': None,
                'tenor_raw': None,
                'bond_code': code,
                'market': mkt,
                'bond_name': name,
                'yield_pct': None if cash else price,
                'exercise_flag': ex_f,
                'is_exercise': True if ex_f == '行权' else (False if ex_f == '到期' else None),
                'net_price': price if cash and label != '全价' else None,
                **({'full_price': price} if label == '全价' else {}),
                'volume_wan': vol,
                'settlement_raw': None,
                'clearing_time': None,
                'seller_raw': None,
                'buyer_raw': None,
                'counterparty_name': None,
                'our_direction': our_d,
                'our_direction_cn': '买入(收券)' if our_d == 'bid' else '卖出(出券)',
                'evidence_text': m.group(0).strip(),
            })
            consumed_spans.append((m.start(), m.end()))

    # 3. 每条正式回执单独取标的、价量与双方。允许买卖方另起两行，不能跨券拼接。
    until = 0
    released = None
    for index, row in enumerate(lines):
        a, end = row.span()
        if a in excluded or a < until or any(u <= a and end <= v for u, v in consumed_spans):
            continue
        line = row[0]
        if line.lstrip().startswith('[withdraw msg]'):
            continue
        prior = lines[index - 1][0] if index and lines[index - 1].end() > until else ''
        request = requests.get(a)
        require_full = request is not None and request != released
        if _TICKET_NEGATIVE.search(line) or (
            _TICKET_NEGATIVE.search(prior) and not _ticket_has_code(prior)
            and not all('要素' in marker[0] for marker in _TICKET_NEGATIVE.finditer(prior))
            and not re.search(r'[。!]\s*$', prior)
        ):
            continue
        amendments = _ticket_short_amendments(line)
        if amendments is not None:
            if require_full:
                continue
            if not amendments and ticket_issues is not None:
                ticket_issues.append({'code': 'DEAL_AMEND_CONFLICT'})
            positions.extend([a] * len(amendments))
            deals.extend(amendments)
            consumed_spans.append((a, end))
            until = end
            continue

        dark = re.search(r'\s+暗盘\s+(?=\d)', line)
        if dark:
            line = line[:dark.start()]
            end = a + len(line)
        elif _ticket_has_code(line) or BOND_NAME_QUOTE_RE.search(line):
            # 明确的买卖方标签或独立转让关系可另起一行，遇到另一只券或其他对话即止。
            for following in lines[index + 1:index + 4]:
                next_line = following[0].lstrip()
                if _TICKET_AGREEMENT.fullmatch(next_line.strip(' \t】])）')) and (
                        _TICKET_TRANSFER.search(s[a:end]) or _TICKET_PARTY_LABEL.search(s[a:end])):
                    end = following.end()
                    break
                if _TICKET_PARTY_LABEL.match(next_line):
                    if _SIDE_WORD_RE.search(next_line) and (_ticket_has_code(next_line) or _ticket_bond_name(next_line)):
                        break
                    end = following.end()
                    continue
                if (end == row.end() and not _TICKET_TRANSFER.search(line)
                        and _TICKET_TRANSFER.match(next_line) and not _ticket_has_code(next_line)
                        and (not _SIDE_WORD_RE.search(line) or re.search(r'发\S*请求|约定号', next_line))
                        and (_SPOT_MARKED_CASH_RE.search(line) or SETTLEMENT_TOKEN_RE.search(line)
                             or (prior and SETTLEMENT_TOKEN_RE.search(prior)))):
                    end = following.end()
                    continue
                break
            line = s[a:end]
            # 同一条消息内独占一行的清算标题只并入紧随的明细，不跨对话继承。
            header = _TICKET_SETTLEMENTS.sub('', prior).strip()
            if (prior and not SETTLEMENT_TOKEN_RE.search(line) and SETTLEMENT_TOKEN_RE.search(prior)
                    and (not header or re.fullmatch(r'[^\d\n]{0,16}(?:交易|成交|清算|交割)[^\d\n]{0,8}', header))):
                a = lines[index - 1].start()
                line = s[a:end]
        if _TICKET_NEGATIVE.search(line):
            continue
        leg = re.search(r'(?:^|】|\s)(\d{1,3})\)\s*', line)
        cleaned = _LEADING_LEG_NO_RE.sub('', strip_broker_decor(line))
        if _TICKET_TRANSFER.search(cleaned):
            # 先保留整句完成否定判断。交易标签中的序号不能成为第二个收益率。
            cleaned = _TICKET_NUMBERED_HEADING.sub('', cleaned)
        accounts = {}
        seller, buyer, head = _ticket_parties(
            cleaned, accounts, message_direction=message_direction, identity_profile=identity_profile,
        )
        transfer = bool(seller and buyer)
        directional = re.match(r'^\s*(?:[【\[]?(?:更正|订正|修正)[】\]]?\s*[:：]?\s*)?(买入|卖出)(?!方)', cleaned)
        if not transfer and not directional:
            continue
        if not transfer and re.search(r'中债|中证|估值|票面|久期|发行量|发行规模|债券余额|--\s*/|/\s*--', head):
            continue

        # 日期、期限、约定号和席位必须在任何数字识别之前剥离。
        head = _TICKET_TRADE_DATE.sub(' ', _TICKET_META.sub(' ', head))
        tenor = _TICKET_TENOR.search(head)
        head = _TICKET_TENOR.sub(' ', head)
        settlement = _ticket_settlement(head)
        head = _TICKET_SETTLEMENTS.sub(' ', head)
        head = re.sub(r'(?<![\d.])\(?\d{1,2}\s*\)', ' ', head)
        code_m = _TICKET_CODE.search(head)
        code, market = split_code_market(code_m[0]) if code_m else (None, None)
        if code_m:
            head = head[:code_m.start()] + ' ' + head[code_m.end():]
            head = re.sub(r'\(\s*\)', ' ', head)
        name = _ticket_bond_name(head)
        if not code and not (name and settlement and transfer):
            continue
        if name:
            head = head.replace(name, ' ', 1)
        if not transfer and not settlement:
            continue
        if not settlement:
            pure_md = re.search(r'(?<![\d.])((?:1[0-2]|0?[1-9])\.(?:3[01]|[12]\d|0[1-9]))\s*$', head)
            if pure_md and re.search(r'\d+\.\d+|净价|全价|\d+%', head[:pure_md.start()]):
                settlement = pure_md[1]
                head = head[:pure_md.start()]
        size_parts = []
        pv = _ticket_price_volume(head, size_parts=size_parts)
        if not pv or (require_full and not (settlement and transfer)):
            continue
        # 补要素本身没有交易含义。只有后续独立的完整单据能解除该提示，约定号可缺省。
        if require_full:
            released = request
        numbers = {x[1].upper() for x in _TICKET_AGREEMENT.finditer(line) if not re.fullmatch(r'[Xx_-]+', x[1])}
        if len(numbers) > 1:
            if ticket_issues is not None:
                ticket_issues.append({'code': 'DEAL_AGREEMENT_CONFLICT'})
            consumed_spans.append((a, end))
            until = end
            continue
        evidence = {}
        if numbers:
            evidence['agreement_no'] = next(iter(numbers))
        rate, net, full, volume = pv
        exercise = '行权' if re.search(r'(?<!非)行权(?!日)', head) else '到期' if '到期' in head else None
        side = _ticket_direction(seller, buyer, identity_profile, counterparty_institution, our_institution,
                                 line=cleaned, evidence=evidence)
        printed_side = directional or re.search(r'(?<!不)(买入|卖出)(?!方)', head)
        if side is None and printed_side and not evidence.get('direction_conflict'):
            local_buy = (printed_side[1] == '买入') != (message_direction == 'received' and not transfer)
            side = 'bid' if local_buy else 'ofr'
        cp_name = seller if side == 'bid' else buyer if side == 'ofr' else None
        if side in ('bid', 'ofr'):
            own, peer = ('买', '卖') if side == 'bid' else ('卖', '买')
            for role, party in (('本', own), ('对', peer)):
                if accounts.get(role):
                    accounts.setdefault(party, accounts[role])
        form, _, display = format_deal_price_display(rate, net_price=net, full_price=full)
        positions.append(a)
        deals.append({
            **evidence,
            'confirmation_stage': 'broker_ticket',
            'broker_raw': _extract_broker(line),
            'leg_no': int(leg[1]) if leg else None,
            'tenor_raw': tenor[0].strip() if tenor else None,
            'bond_code': code, 'market': market, 'bond_name': name,
            'yield_pct': rate, 'net_price': net, 'full_price': full,
            'price_form': form, 'price_display': display,
            'exercise_flag': exercise,
            'is_exercise': exercise == '行权' if exercise else None,
            'volume_wan': volume,
            **({'volume_parts_wan': size_parts} if len(size_parts) > 1 else {}),
            'settlement_raw': settlement, 'clearing_time': settlement,
            'seller_raw': seller, 'buyer_raw': buyer,
            **({'seller_account_raw': accounts['卖']} if '卖' in accounts else {}),
            **({'buyer_account_raw': accounts['买']} if '买' in accounts else {}),
            # 方向未定时按本方、对方标签原样保留，待口头单或询价定向后再投影到买卖侧。
            **({'our_account_raw': accounts['本']} if side is None and accounts.get('本') else {}),
            **({'counterparty_account_raw': accounts['对']} if side is None and accounts.get('对') else {}),
            'counterparty_name': cp_name, 'our_direction': side,
            'our_direction_cn': '买入(收券)' if side == 'bid' else ('卖出(出券)' if side == 'ofr' else None),
            'evidence_text': line.strip(),
        })
        # 只在明细自身成立后移除独立标题。引用位置仍指向明细首行，后续询价保持原位。
        if (_TICKET_CONFIRM_HEADING.fullmatch(strip_broker_decor(prior))
                or re.fullmatch(r'[^\d\n]{0,18}(?:今天|今日|当天)(?:的)?(?:成交|交易)[哈啦哦~!。,:\s]*', prior)):
            a = lines[index - 1].start()
        consumed_spans.append((a, end))
        until = end

    if not consumed_spans:
        return deals, s

    chars = list(s)
    for a, b in consumed_spans:
        for i in range(a, min(b, len(chars))):
            chars[i] = ' '
    ordered = sorted(zip(positions, deals), key=lambda pair: pair[0])
    deals = [d for _, d in ordered]
    remainder = re.sub(r'------------单券汇总------------', lambda m: ' ' * len(m[0]), ''.join(chars))
    if ticket_positions is not None:
        ticket_positions.extend(pos for pos, _ in ordered)
        return deals, remainder
    return deals, remainder.strip()


_SIDE_WORD_RE = re.compile(r'(?<![a-z])(ofr|offer|bid)(?![a-z])', re.I)
_TABLE_CODE_RE = re.compile(r'(\d{6,9})(?:\.(IB|SH|SZ|BJ))?', re.I)
_MARKET_AMOUNT = r'(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?(?:kw?|ed?|w|千万|亿元?|万元?)?'
_DIRECTED_PROPOSAL_RE = re.compile(
    rf'(?:^|[\s,;、。])(?P<proposal>(?P<price>\d{{1,2}}\.\d+)%?\s*给[你我]\s*'
    rf'(?P<amount>{_MARKET_AMOUNT}))\s*[!。~]*$', re.I,
)


def _split_directed_proposal(line: str) -> tuple[str, str]:
    """只拆独立、肯定的定向价量。条件、疑问、否定仍由对话层判断。"""
    match = _DIRECTED_PROPOSAL_RE.search(line)
    if not match or not 0.3 <= float(match['price']) <= 15 or not parse_single_volume(match['amount']):
        return line, ''
    prefix = line[:match.start()].strip()
    if re.search(r'如果|要是|假如|不行|不能|不给|撤销|取消|[?？]', prefix):
        return line, ''
    return prefix, match['proposal']


def _market_side(word: str) -> str | None:
    if word.lower() in ('ofr', 'offer', '卖', '卖出', '出'):
        return 'ofr'
    if word.lower() in ('bid', '买', '买入', '收'):
        return 'bid'
    return None


def _header_side(text: str) -> str | None:
    sides = {_market_side(m.group()) for m in _SIDE_WORD_RE.finditer(text)}
    if not sides:
        sides = {_market_side(w) for w in re.findall(r'卖出|买入', text)}
    return next(iter(sides)) if len(sides) == 1 else None


def _quantity_columns(keys: list[str]) -> dict[str, int]:
    cols = {}
    for i, key in enumerate(keys):
        label = re.fullmatch(r'(bid|ofr|offer|买入|卖出|买|卖)?[-_]?(?:挂单|挂牌|报)?'
                             r'(?:金额|数量|量|面额)(?:万元?|亿元?)?', key)
        if label:
            side = _market_side(label[1]) if label[1] else 'shared'
            if side in cols:
                return {}  # 同侧多个数量列不能仅靠先后顺序确定
            cols[side] = i
    return cols


def _table_amount(token: str, heading: str) -> float | None:
    """明确的数量列可含小额。显式单位优先，无单位时才跟随列头。"""
    value = token.replace(',', '').strip('* ')
    if re.fullmatch(r'\d+(?:\.\d+)?', value):
        unit = '亿' if '亿' in heading else '万'
        value += unit
    return parse_single_volume(value)


# 每券每侧独立定价。净价、全价、收益率、待核和只报量分别为 N、F、Y、X、Z。
_PRICE_MONEY = r'(?:人民币(?:元)?|CNY|RMB|¥|元|USD|HKD|美元|港元|\$|€|EUR|JPY)'
_PRICE_LABEL = r'(?:净价|全价|净值|报(?:价)?|价格)'
_PRICE_SEP = r'(?:[:：][ \t]*|[ \t]+(?:[:：][ \t]*)?)'
_PRICE_HEAD = rf'(?:(?:人民币(?:元)?|CNY|RMB|¥|USD|HKD|美元|港元|\$|€|EUR|JPY|{_PRICE_LABEL}){_PRICE_SEP}?)'
_PRICE_RATE_KW = r'(?:折(?:合|算)(?:收益率|到期收益率|YTM)?|收益率|到期收益率|YTM)'
_PRICE_CLASS_RE = re.compile(
    rf'(?<![0-9A-Za-z.])(?P<pre>(?:{_PRICE_HEAD}){{0,4}})'
    r'(?P<amount>\d{1,6}(?:\.\d+)?)(?![0-9.%万亿千年月日]|[kwe](?![a-z])|[DY]\b)'
    rf'(?P<label>(?:[ \t]*(?:{_PRICE_MONEY}|(?:净价|全价){_CASH_SUFFIX_BOUNDARY})){{0,5}})'
    r'(?P<notes>(?:[ \t]*\([^()\n]{1,40}\)){0,3})'
    rf'(?P<after>(?:[ \t]*(?:全价|净价){_CASH_SUFFIX_BOUNDARY})?)'
    rf'(?P<rate>(?:[ \t]*[,，]\s*(?:{_PRICE_RATE_KW}{_PRICE_SEP}?)?'
    rf'|[ \t]+(?:{_PRICE_RATE_KW}{_PRICE_SEP}?|[:：][ \t]*)?'
    rf'|{_PRICE_RATE_KW}{_PRICE_SEP}?'
    rf'|[:：][ \t]*)?\d{{1,2}}(?:\.\d+)?[ \t]*%)?',
    # 保留紧随独立百分比的价型词，在下面的标记范围中识别。
    re.I,
)
_PRICE_FORM_MARK = re.compile(r'净价|全价|(?<=[(%\s,，])(?:净|全)(?=[)\s,，\d]|$)')
_PRICE_META = re.compile(r'(?:票面(?:利率)?|估值|中债|中证|久期|利差|基准|到期日|发行利率)[^()，,;]{0,18}', re.I)
_PRICE_Y = re.compile(r'(?<![\d.])(-?\d{1,2}(?:\.\d+)?)\s*%')
_PRICE_RISK_TEXT = {
    'QUOTE_PRICE_FORM_UNKNOWN': '有价格，但未说明净价或全价，也没有可用收益率。请确认价型。',
    'QUOTE_PRICE_FORM_CONFLICT': '同一侧的净价和全价标记冲突或缺少对应金额。请核对。',
    'QUOTE_PRICE_AMBIGUOUS': '同一侧存在多个报价，无法唯一确定有效价格。',
    'QUOTE_CURRENCY_UNKNOWN': '币种不在本次人民币报价识别范围，请核对。',
}


def _price_result(kind, value=None, ref=None, risk=None):
    x = {'kind': kind, 'value': value}
    if ref is not None:
        x['ref_yield_pct'] = ref
    if risk:
        x['risk'] = risk
    return x


def _price_error(code='QUOTE_PRICE_FORM_UNKNOWN'):
    return _price_result('X', risk=code)


def _price_candidates(text, header=''):
    s = norm_spot_text(text)
    found = []
    # 无单位的整百数字也可能是数量。只有独立报量、价位列或独立报价语义才按现金价处理。
    separate_vol = bool(re.search(
        rf'(?<![\w.])(?:\d+(?:\.\d+)?\s*{_BOOK_UNIT}|\d{{4,6}}(?:\.00)?)(?![0-9A-Za-z.])', s, re.I,
    ))
    integer_par = bool(re.fullmatch(r'(?:\s*(?:bid|ofr|offer|收|出|买|卖))?\s*100\s*(?:(?:bid|ofr|offer|收|出|买|卖)\s*)?', s, re.I))
    bond_spans = _instrument_spans(s)
    for m in _PRICE_CLASS_RE.finditer(s):
        if any(a < m.end('amount') and b > m.start('amount') for a, b in bond_spans):
            continue
        value = float(m['amount'])
        pre = (m['pre'] or '') + (m['label'] or '')
        notes = (m['notes'] or '') + (m['after'] or '') + (m['rate'] or '')
        continuation = re.match(r'\s*(净价|全价)', s[m.end() :]) if m['rate'] else None
        end = m.end()
        if continuation:
            notes += continuation[0]
            end += len(continuation[0])
        tags = {w[0] for w in _PRICE_FORM_MARK.findall(pre + notes)}
        tags.update(w[0] for w in _PRICE_FORM_MARK.findall(header))
        has_money = bool(re.search(_PRICE_MONEY, pre + header, re.I))
        # 无显式净/全价标签及价格前缀的裸「N元」，仅在合理债价区间 [10, 500] 内按现金价识别，避免把 10000元 等面额误判为净价。
        if (not tags and not header and not (m['pre'] or '').strip()
                and not ('%' in (m['notes'] or ''))
                and re.fullmatch(r'\s*元\s*', m['label'] or '')
                and not (10.0 <= value <= 500.0)):
            continue
        # 量在前收益率在后是正常报量，不按小括号内的收益率解释。
        explicit = bool(tags or has_money or ('%' in (m['notes'] or '')) or re.search('价格|报价', pre))
        if not explicit:
            if not (
                15 < value < 1000
                and (header or integer_par or (100 <= value <= 200 and separate_vol)
                     or (15 < value < 100 and '.' in m['amount'] and separate_vol)
                     or ('.' in m['amount'] and not m['amount'].endswith('.00')))
            ):
                continue
            if (re.search(r'(?:数量|面值|成交量|报价量|约定号|席位|报价编号|金额|量|QT号?)\s*[:：]?\s*$', s[:m.start()], re.I)
                    or re.match(r'\s*(?:万|亿|kw?|w|ed?|[YD]\b|bp|号|年|天|%)', s[m.end():], re.I)):
                continue
        if re.search(r'USD|HKD|美元|港元|\$|€|EUR|JPY', pre + notes + header, re.I):
            dec = _price_error('QUOTE_CURRENCY_UNKNOWN')
        elif len(tags) > 1:
            dec = _price_error('QUOTE_PRICE_FORM_CONFLICT')
        else:
            rate_note = _PRICE_META.sub(' ', notes)
            rates = set(float(x) for x in _PRICE_Y.findall(rate_note))
            rates.update(
                float(x)
                for x in re.findall(r'(?:收益率|YTM)\s*[:：]?\s*(-?\d{1,2}(?:\.\d+)?)(?![\d.])', rate_note, re.I)
            )
            if len(rates) > 1:
                dec = _price_error('QUOTE_PRICE_AMBIGUOUS')
            elif tags:
                dec = _price_result('N' if '净' in tags else 'F', value, next(iter(rates), None))
            elif rates:
                dec = _price_result('Y', next(iter(rates)))
            elif 0.3 <= value <= 15 and not has_money:
                dec = _price_result('Y', value)
            else:
                dec = _price_result('N', value)
        found.append((m.start(), end, dec))
    if not found:
        # 标记只跟着百分比，没有可以绑定的金额时不推断元价。
        bad = re.search(r'(?:\d+(?:\.\d+)?\s*%\s*(?:净价|全价)|(?:净价|全价)\s*\d+(?:\.\d+)?\s*%)', s)
        if bad:
            return [(bad.start(), bad.end(), _price_error('QUOTE_PRICE_FORM_CONFLICT'))]
    return found


def _market_price_atom(txt, header=''):
    value = norm_spot_text(txt).strip(' *')
    clauses = _price_candidates(value, header)
    if clauses:
        if len(clauses) != 1:
            return _price_error('QUOTE_PRICE_AMBIGUOUS')
        return clauses[0][2]
    if re.fullmatch(r'\d+(?:\.\d+)?\s*%?', value):
        v = float(value.rstrip('%'))
        if 0.3 <= v <= 15 or value.endswith('%'):
            return _price_result('Y', v)
        if header and 15 < v < 1000:
            return _price_result('N', v)
    return None


def _align_price_columns(tokens, headers, price_slots):
    # 非价格列各保留一个位置。只允许价格列吸收可完整解释的币种或修饰语。
    if len(tokens) <= len(headers):
        return tokens
    paths = []

    def visit(j, n, cells):
        if len(paths) > 1:
            return
        if j == len(headers):
            if n == len(tokens):
                paths.append(cells)
            return
        kmax = len(tokens) - n - (len(headers) - j - 1)
        if kmax < 1:
            return
        if j not in price_slots:
            visit(j + 1, n + 1, cells + [tokens[n]])
            return
        for length in range(1, min(8, kmax) + 1):
            piece = ' '.join(tokens[n : n + length])
            if length > 1:
                matches = _price_candidates(piece, headers[j])
                if len(matches) != 1 or matches[0][0] != 0 or matches[0][1] != len(piece):
                    continue
            visit(j + 1, n + length, cells + [piece])

    visit(0, 0, [])
    return paths[0] if len(paths) == 1 else tokens


def _put_market_prices(q, legs):
    if not legs:
        return
    q['market_prices'] = legs
    for side in ('bid', 'ofr'):
        d = legs.get(side, {})
        q[side + '_yield_pct'] = d.get('value') if d.get('kind') == 'Y' else None
        q.pop(side + '_price_yuan', None)
    q['net_price'] = q['full_price'] = q['yield_pct'] = None
    q['price_notation'] = None
    q['anchor_yield_pct'] = None
    if len(legs) == 1:
        k = next(iter(legs.values()))
        name = {'Y': 'yield_pct', 'N': 'net_price', 'F': 'full_price'}.get(k['kind'])
        if name:
            q[name] = k['value']
            q['price_notation'] = {'Y': 'ABSOLUTE', 'N': 'NET_PRICE', 'F': 'FULL_PRICE'}[k['kind']]
            if k['kind'] == 'Y':
                q['anchor_yield_pct'] = k['value']
    q['raw_price_token'] = None if any(leg.get('risk') for leg in legs.values()) else q.get('raw_price_token')


# 盘口只在数量位接受空档和加号。先识别整段，再交给 parse_volume_expr 汇总实际分笔。
_BOOK_NUMBER = r'(?:\d{1,3}(?:,\d{3})+|\d+)'
_BOOK_SIZE_PART = rf'(?:--|{_BOOK_NUMBER}(?:\.\d+)?\s*{_BOOK_UNIT}|{_BOOK_NUMBER}(?:\.00)?)\*{{0,2}}'
_BOOK_SIZE = rf'{_BOOK_SIZE_PART}(?:\+{_BOOK_SIZE_PART})*(?![A-Za-z0-9.%+*])'
_BOOK_LOT = re.compile(
    rf'(?<![\d.A-Za-z])({_BOOK_NUMBER}(?:\.\d+)?(?:[ \t]*{AMOUNT_UNIT_PATTERN})?)'
    r'\*{0,2}(?:[ \t]*(\([^()\n]{1,32}\)|行权(?!日)|到期(?!日)|净价|全价|收益率))?\*{0,2}(?![\d.%A-Za-z])', re.I,
)


def _book_lot_terms(text):
    """先将同侧每项的批注绑定到数量，再让盘口语法按原先顺序拆左右两侧。"""
    if '+' not in text or not re.search(r'行权|到期|净价|全价|收益率|换券|\*', text):
        return text, []
    tokens = list(_BOOK_LOT.finditer(text))
    groups = []
    start = 0
    for i, token in enumerate(tokens):
        if i + 1 < len(tokens) and text[token.end():tokens[i + 1].start()].strip() == '+':
            continue
        group = tokens[start:i + 1]
        start = i + 1
        if len(group) < 2:
            continue
        terms = []
        for m in group:
            note = m[2] or ''
            terms.append({key: hit[0] for key, pattern in (
                ('exercise_flag', r'行权(?!日)|到期(?!日)'), ('price_form', r'净价|全价|收益率')
            ) if (hit := re.search(pattern, note))})
        expression = '+'.join(re.sub(r'\s+', '', m[1]) for m in group)
        total, parts = parse_volume_expr(expression)
        if total and len(parts) == len(terms):
            groups.append((group[0].start(), token.end(), expression, parts, terms))
    for a, b, expression, _, _ in reversed(groups):
        text = text[:a] + expression + text[b:]
    return text, groups


def _apply_book_lots(quote, raw, groups):
    for _, end, _, parts, terms in groups:
        if all(term == terms[0] for term in terms):
            continue
        candidates = [s for s in ('bid', 'ofr') if quote.get(s + '_volume_parts_wan') == parts]
        if not candidates:
            continue
        side = candidates[0] if len(candidates) == 1 or '/' in raw[end:] else candidates[1]
        lots = [dict(term, volume_wan=size) for size, term in zip(parts, terms)]
        quote.setdefault('volume_lots', {})[side] = lots
        quote[side + '_volume_wan'] = parts[0]
        if side == 'ofr' or quote.get('ofr_volume_wan') is None:
            quote['volume_wan'] = parts[0]
            quote['exercise_flag'] = lots[0].get('exercise_flag')
        form = lots[0].get('price_form')
        leg = (quote.get('market_prices') or {}).get(side)
        if form in ('净价', '全价') and leg and leg.get('kind') in ('N', 'F'):
            leg['kind'] = 'N' if form == '净价' else 'F'
            _put_market_prices(quote, quote['market_prices'])


def _market_leg_plan(text, side_hint=None):
    # 不使用虚拟价格或整行的最后一个数字。先绑定金额及其注释，再解析独立报量。
    hits = _price_candidates(text)
    if not hits:
        return None
    s = re.sub(r'QP\d+Q', lambda m: ' ' * len(m[0]), text)
    for idx, (a, b, _) in reversed(list(enumerate(hits))):
        s = s[:a] + f' QP{idx}Q ' + s[b:]
    s = re.sub(r'\([^()]*\)', ' ', s)

    def amount(v):
        for token in re.finditer(rf'(?<![.+\dA-Za-z]){_BOOK_SIZE}', v, re.I):
            total, parts = parse_volume_expr(token[0])
            if total is not None:
                return total, parts
        return None, []

    def price(token):
        km = re.fullmatch(r'QP(\d+)Q', token.strip('* '))
        if km:
            return hits[int(km[1])][2]
        return _market_price_atom(token)

    def side_row(v):
        markers = list(re.finditer(r'QP(\d+)Q', v))
        if len(markers) > 1:
            return _price_error('QUOTE_PRICE_AMBIGUOUS'), amount(v)
        if markers:
            return price(markers[0][0]), amount(v)
        py = re.search(r'(?<![.\dA-Za-z])(?:\d+\.\d+%?|\d+%)(?![\d.])', v)
        return (price(py[0]) if py else None), amount(v)

    left, sep, right = s.partition('/')
    if sep:
        if '/' in right:
            # 分离的双边价格对、数量对。
            p = re.search(
                rf'(QP\d+Q|--|\d+(?:\.\d+)?%?)\s*\*?\s*/\s*(QP\d+Q|--|\d+(?:\.\d+)?%?)\s*\*?\s+({_BOOK_SIZE})\s*/\s*({_BOOK_SIZE})',
                s,
                re.I,
            )
            if p:
                return {'bid': (price(p[1]), parse_volume_expr(p[3])), 'ofr': (price(p[2]), parse_volume_expr(p[4]))}
        x, y = side_row(left), side_row(right)
        if x[0] and y[0]:
            return {'bid': x, 'ofr': y}
        if x[0] and '--' in right:
            return {'bid': x}
        if y[0] and '--' in left:
            return {'ofr': y}
    sd = _SIDE_WORD_RE.search(s)
    direction = _market_side(sd[0]) if sd else side_hint
    if direction not in ('bid', 'ofr'):
        c = re.search(r'买入|卖出|买|卖|收|出', s)
        direction = _market_side(c[0]) if c else 'ofr'
    return {direction: side_row(s)}


def _parse_tabular_quotes(s: str, *, remainder: list[str] | None = None) -> list[dict] | None:
    """按表头对齐列，保留空单元格。估值、评级、票面不能递补为报价。"""
    lines = [ln.strip() for ln in s.splitlines() if ln.strip()]
    for idx, ln in enumerate(lines[:4]):
        if '代码' not in ln or not re.search('简称|名称', ln):
            continue
        headers = ln.split()
        keys = [re.sub(r'\(.*?\)', '', h).rstrip('%:').lower() for h in headers]
        code_col = next((i for i, k in enumerate(keys) if k.endswith('代码')), None)
        name_col = next((i for i, k in enumerate(keys) if k.endswith(('简称', '名称'))), None)
        qty_cols = _quantity_columns(keys)
        px_cols = {}
        for i, k in enumerate(keys):
            if i in qty_cols.values():
                continue
            if k in ('bid', 'bid价', '买价', '买入价') or k.startswith('bid-'):
                px_cols['bid'] = i
            elif k in ('ofr', 'ofr价', 'offer', '卖价', '卖出价') or k.startswith('ofr-'):
                px_cols['ofr'] = i
            elif k in ('价格', '挂单价', '挂单价格', '挂牌价', '报价', '收益率', '净价', '全价'):
                px_cols['single'] = i
        if code_col is not None and name_col is not None and qty_cols and px_cols:
            break
    else:
        return None

    def column(key: str) -> int | None:
        return next((i for i, k in enumerate(keys) if key in k), None)

    title = '\n'.join(lines[:idx])
    common_side = _header_side(title)
    if not common_side and len(qty_cols) == 1 and 'shared' not in qty_cols:
        common_side = next(iter(qty_cols))
    side_col = column('方向')
    tenor_col = column('期限') if column('期限') is not None else column('年限')
    rating_col = column('评级')
    valuation_col = column('估值')
    coupon_col = column('票面')
    is_mm = '年限说明' in ln and '债券名称' in ln
    count = len(headers)
    quotes = []
    for line in lines[idx + 1:]:
        body, proposal = _split_directed_proposal(line)
        if proposal and not body and quotes:
            if remainder is not None:
                quotes[-1]['_directed_proposal'] = proposal
                remainder.append(proposal)
            continue
        if proposal and body:
            line = body
        clean = strip_broker_decor(line).strip(' ')
        tabular = '\t' in clean
        cells = [c.strip() for c in clean.split('\t')] if tabular else clean.split()
        row_side = _market_side(cells[0]) if cells else None
        if row_side and side_col != 0:
            cells.pop(0)
        if not tabular and len(cells) > count:
            cells = _align_price_columns(cells, headers, set(px_cols.values()))
        if tabular and len(cells) < count:
            # 消息清洗可能已经去掉行尾的制表符。只补空列，绝不移动既有单元格。
            cells.extend([''] * (count - len(cells)))
        # 做市列表的期限、括注可含空格。用代码定位起点，用末端价格/数量限定券名。
        if len(cells) != count or not _TABLE_CODE_RE.fullmatch(cells[code_col]):
            match = BOND_CODE_FULL_RE.search(clean)
            if match:
                left = clean[:match.start()].strip().split()
                right = clean[match.end():].strip().split()
                if row_side and left and side_col != 0:
                    left.pop(0)
                if is_mm and code_col == 1 and name_col == 2 and len(right) >= 3:
                    left = [' '.join(left)]
                    right = [''.join(right[:-2]), *right[-2:]]
                if len(right) == count - code_col - 1 and len(left) == code_col:
                    cells = [*left, match[0], *right]
        local_side = _header_side(clean)
        other_side = local_side and 'single' not in px_cols and local_side not in px_cols
        if other_side or len(cells) != count or not _TABLE_CODE_RE.fullmatch(cells[code_col]):
            # 表格之后可能跟着另一个方向的独立报价或真正的口语回复。
            dialogue = re.search(
                r'我[要买卖收出]|成交|修改|改价|撤单|给我|给你|继续|[吗么呢?？]'
                r'|^(?:拿|收|出|买|卖|可以|好|确认|不要|不出|改|撤|[+\-]?\d+(?:\.\d+)?$)'
                r'|(?<![a-z])(?:done|gvn|tkn|ref|ok)(?![a-z])', clean, re.I,
            )
            if not dialogue and _SIDE_WORD_RE.search(clean) and (BOND_CODE_FULL_RE.search(clean) or BOND_NAME_QUOTE_RE.search(clean)):
                q, tail = _parse_single_quote_segment(clean, assume_market=True)
                if q and any(q.get(k) is not None for k in ('yield_pct', 'volume_wan')):
                    quotes.append(q)
                    if tail and remainder is not None:
                        remainder.append(tail)
                    continue
            if remainder is not None and dialogue:
                remainder.append(line)
            continue
        if side_col is not None:
            row_side = _market_side(cells[side_col])
        prices = dict(px_cols)
        if 'single' in prices:
            side = row_side or common_side
            if not side or len(prices) != 1:
                continue
            prices = {side: prices['single']}
        code, market = split_code_market(cells[code_col])
        tenor = cells[tenor_col] if tenor_col is not None else None
        if tenor and '年' in headers[tenor_col] and re.fullmatch(r'\d+(?:\.\d+)?', tenor):
            tenor += 'Y'
        def rate_at(col: int | None) -> float | None:
            value = cells[col].rstrip('%') if col is not None else ''
            return float(value) if re.fullmatch(r'\d+(?:\.\d+)?', value) else None

        q = {
            'bond_code': code, 'market': market, 'bond_name': cells[name_col],
            'tenor_raw': tenor, 'exercise_flag': None, 'side_source': 'structure',
            'bid_yield_pct': None, 'ofr_yield_pct': None,
            'bid_volume_wan': None, 'ofr_volume_wan': None,
            'bid_volume_parts_wan': [], 'ofr_volume_parts_wan': [],
            'net_price': None, 'valuation_cnbd': rate_at(valuation_col),
            'valuation_csi': None, 'coupon_pct': rate_at(coupon_col),
            'rating_raw': cells[rating_col] if rating_col is not None else None,
            'settlement_raw': None, 'broker_raw': _extract_broker(line),
            'price_notation': 'ABSOLUTE', 'tags': ['做市券'] if is_mm else ['表格报价'],
            'evidence_text': line,
        }
        sides = []
        bound = {}
        typed = False
        for side, col in prices.items():
            qty_col = qty_cols.get(side, qty_cols.get('shared'))
            qty = _table_amount(cells[qty_col], headers[qty_col]) if qty_col is not None else None
            token = cells[col]
            decision = _market_price_atom(token, headers[col])
            if decision is not None:
                bound[side] = decision
                if decision['kind'] == 'Y':
                    q[side + '_yield_pct'] = decision['value']
                if decision['kind'] != 'Y' or _price_candidates(token, headers[col]):
                    typed = True
            else:
                # 共用量不能复制到双边报价的空侧。明确单侧但只报量时保留量。
                if not qty or (len(prices) > 1 and side not in qty_cols and '票面' not in token):
                    continue
                bound[side] = _price_result('Z')
            sides.append(side)
            q[side + '_volume_wan'] = qty
            q[side + '_volume_parts_wan'] = [qty] if qty is not None else []
        if not sides:
            continue
        q['quote_side'] = sides[0] if len(sides) == 1 else 'bilateral'
        q['yield_pct'] = q['ofr_yield_pct'] if q['ofr_yield_pct'] is not None else q['bid_yield_pct']
        q['volume_wan'] = q['ofr_volume_wan'] if q['ofr_volume_wan'] is not None else q['bid_volume_wan']
        q['raw_price_token'] = '/'.join(cells[prices[k]] for k in ('bid', 'ofr') if k in sides)
        q['anchor_yield_pct'] = q['valuation_cnbd']
        if typed:
            _put_market_prices(q, bound)
        if proposal and remainder is not None:
            q['_directed_proposal'] = proposal
            remainder.append(proposal)
        quotes.append(q)
    return quotes


def _mask_quote_metadata(segment: str) -> tuple[str, dict]:
    """提取并遮罩票面、估值、久期、发行量、日期、时间戳等非报价数字，防止干扰盘口价量提取。"""
    meta = {
        'valuation_cnbd': None,
        'valuation_csi': None,
        'coupon_pct': None,
        'rating_raw': None,
        'broker_raw': _extract_broker(segment),
        'exercise_flag': None,
        'settlement_raw': None,
        'tags': [],
    }
    work = segment

    def blank(m: re.Match) -> str:
        return ' ' * (m.end() - m.start())

    if '暗盘' in work:
        meta['tags'].append('暗盘')
    if '私募' in work:
        meta['tags'].append('私募')
    elif '小公募' in work:
        meta['tags'].append('小公募')
    elif '公募' in work:
        meta['tags'].append('公募')
    if '请示' in work:
        meta['tags'].append('请示')

    # 中债估值 / 昨日中债 / 估值（含行权/到期说明）
    cnbd_re = re.compile(
        r'(?:昨日)?中债(?:估值)?(?:\s*\([^()]{1,8}\))?\s*[:：]?\s*(\d+\.\d+)(?:\s*[|/]\s*\d+\.\d+)?权?(?:\s*行权/到期|\s*\(行/到\))?'
        r'|(?<!中证)估值\s*[:：]\s*(\d+\.\d+)(?:\s*[|/]\s*\d+\.\d+)?(?:\s*行权/到期|\s*\(行/到\))?'
    )
    for m in cnbd_re.finditer(work):
        if meta['valuation_cnbd'] is None:
            meta['valuation_cnbd'] = float(m.group(1) or m.group(2))
    work = cnbd_re.sub(blank, work)

    # 中证估值
    csi_re = re.compile(r'中证(?:估值)?\s*[:：]?\s*(\d+\.\d+)(?:\s*[|/]\s*\d+\.\d+)?权?(?:\s*行权/到期|\s*\(行/到\))?')
    for m in csi_re.finditer(work):
        if meta['valuation_csi'] is None:
            meta['valuation_csi'] = float(m.group(1))
    work = csi_re.sub(blank, work)

    # 票面利率
    coupon_re = re.compile(r'票面(?:利率)?\s*[:：]?\s*(\d+(?:\.\d+)?)%?')
    for m in coupon_re.finditer(work):
        if meta['coupon_pct'] is None:
            meta['coupon_pct'] = float(m.group(1))
    work = coupon_re.sub(blank, work)

    # 久期 / 发行量 / 规模 / 余额 / 发行期限 / 到期日 / 行权日 / 时间
    noise_patterns = [
        r'久期\s*[:：]?\s*\d+(?:\.\d+)?',
        r'(?:发行量|发行规模|债券余额|当前余额|余额)\s*[:：]?\s*\d+(?:\.\d+)?\s*亿',
        r'发行期限\s*[:：]?\s*\d+[YDyd年天]',
        r'(?:到期日|行权日)\s*[:：]?\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}',
        # 日期的两处分隔符应一致，不能把四位买量 / 带小数的卖量当成年月日。
        r'(?<![0-9])\d{4}([-/.])\d{1,2}\1\d{1,2}(?![0-9])',
        r'(?<![0-9])\d{1,2}:\d{2}:\d{2}(?![0-9])',
        r'[^\s()]{2,30}\(AA\+?\)\s*担保',
        r'[^\s()]{2,30}\(AAA\)\s*担保',
        r'行权\s*/\s*到期|\(\s*行\s*/\s*到\s*\)',
    ]
    for pat in noise_patterns:
        work = re.sub(pat, blank, work)

    # 在遮罩完到期日/行权日之后再提取真实清算交割表达式，防止将到期日(如 2035-04-25)误提取为清算日
    settle_m = SETTLEMENT_TOKEN_RE.search(work)
    if settle_m:
        meta['settlement_raw'] = re.sub(r'\s+', '', settle_m.group(0)).replace('今日', '今天').replace('明日', '明天').upper()
        # 括注中并列的清算选项不能擅自确定为第一个日期。
        options = re.search(r'\([^()]*?(?<![\d.])(\+[01])(?:\s*[/或、,]\s*|\s+)(\+[01])(?!\d)[^()]*\)', work)
        if options and options[1] != options[2] and options.start() <= settle_m.start() < options.end():
            meta['settlement_raw'] = options[1] + '/' + options[2]
    work = SETTLEMENT_DATE_TOKEN_RE.sub(blank, work)
    # 数量后的独立清算速度不参与分项加总。保留真正的数量串和估值加点。
    if settle_m and re.fullmatch(r'\+[01]', settle_m[0]):
        work = work[:settle_m.start()] + ' ' * len(settle_m[0]) + work[settle_m.end():]

    # 严格行权判定：仅当有效报价/有效报量数字本身含『行权』字样（排除空缺位 "--(* 行权)" 及估值说明）时才标为行权
    work_for_ex = re.sub(r'--\s*\(\s*\*?\s*[,，]?\s*(?:行权|到期)\s*\)', ' ', work)
    _vol_u = r'(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)?'
    if re.search(rf'\d+(?:\.\d+)?\s*{_vol_u}\s*\*?%?\s*(?:\(\s*\*?\s*[,，]?\s*)?行权', work_for_ex, re.I):
        meta['exercise_flag'] = '行权'
    elif re.search(rf'\d+(?:\.\d+)?\s*{_vol_u}\s*\*?%?\s*(?:\(\s*\*?\s*[,，]?\s*)?到期(?:\s|$|[)）,，*])', work_for_ex, re.I):
        meta['exercise_flag'] = '到期'
    elif re.search(r'到期\s*[:：]?\s*\d{1,2}\.\d+(?![\d./年月日YD])', work_for_ex, re.I):
        meta['exercise_flag'] = '到期'

    # 评级
    rm = RATING_TOKEN_RE.search(work)
    if rm:
        meta['rating_raw'] = rm.group(0).replace(' ', '')
        work = RATING_TOKEN_RE.sub(blank, work)

    return work, meta


_TIMED_QUOTE_RE = re.compile(
    r'\d{1,2}:\d{2}:\d{2}\s+(\d{1,2}\.\d+)\*?%?\s*(ofr|offer|bid)'
    rf'(?:\s*({_MARKET_AMOUNT}))?\s*$', re.I,
)
_ONLY_AMOUNT_RE = re.compile(
    rf'(?<![a-z])(?:ofr|offer|bid|卖出|买入)\s*({_MARKET_AMOUNT})\s*$', re.I,
)


def _size_first_quote(line: str, code: re.Match | None) -> bool:
    """先报数量的一整行。完整券码、简称、价格和独立方向词缺一不可。"""
    if not code or not BOND_CODE_FULL_RE.fullmatch(code[0]):
        return False
    prefix = strip_broker_decor(line[:code.start()])
    if not re.fullmatch(rf'\s*\d+(?:\.\d+)?\s*{_BOOK_UNIT}\s+', prefix, re.I):
        return False
    rest = line[code.end():].strip()
    quote = re.search(
        r'(?:\s+\d+\.\d+[%*]*\s*(?:ofr|offer|bid)|\s+(?:ofr|offer|bid)\s*\d+\.\d+[%*]*)\s*$',
        rest, re.I,
    )
    return bool(quote and BOND_NAME_QUOTE_RE.fullmatch(rest[:quote.start()].strip()))


def _independent_market_lines(text: str) -> tuple[list[str], str | None] | None:
    """多条独立报价优先按券行切分。纯券头、折行元数据及口语保留原来的分段路径。"""
    if '\n' not in text:
        return None
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    if len(lines) < 2:
        return None
    first = strip_broker_decor(lines[0]).strip()
    heading = _header_side(first) if not re.search(r'\d|[?？]|不要|不出|取消|撤单', first) else None
    body = lines[1:] if heading else lines
    if not body:
        return None
    timed_book = any(_TIMED_QUOTE_RE.search(line) for line in body)
    marked = 0
    for line in body:
        code = BOND_CODE_FULL_RE.search(line)
        decorated = re.search(r'\(\d{6,9}\)\s*[,;:、]?\s*(?:卖出|买入)\s*\d', line)
        if not (code or decorated or (heading and BOND_NAME_QUOTE_RE.search(line))):
            continue
        if not re.search(r'\d', line[(code.end() if code else 0):]):
            continue
        if heading or decorated or (code and (
            (TENOR_TOKEN_RE.search(line) and re.search(r'(?:卖出|买入)\s*\d', line))
            or _size_first_quote(line, code)
            # 每行自带券码及双边价格时，不能把第二行吞作第一行的元数据。
            or (not TENOR_TOKEN_RE.search(line)
                and re.search(r'(?<![\d.])\d{1,3}\.\d+[%*]?\s*/\s*\d{1,3}\.\d+(?![\d.])', line[code.end():]))
            or (_ONLY_AMOUNT_RE.search(line) and re.search(r'发行规模|票面利率|债券余额', line))
            or (timed_book and TENOR_TOKEN_RE.search(line) and '/' in line)
        )):
            marked += 1
    if marked < (1 if heading else 2) or marked < len(body) - 1:
        return None
    return body, heading


def _quote_bond_name(text: str, core: str, code: re.Match | None, *, assume_market: bool) -> str | None:
    """只在已分段行情内扩展简称边界，避免改变对话、询价和成交的标的锚点。"""
    if assume_market and code and core[:code.start()].endswith('('):
        # 无年份的资产支持证券有“简称+期号+分层字母(代码)”写法。方向与报量必须紧随该代码。
        if re.match(r'\)\s*[,;:、]?\s*(?:卖出|买入)\s*\d', core[code.end():]):
            tranche = re.search(r'(?<!\w)([\u4e00-\u9fff]{2,8}\d{1,4}[A-Z]\d{0,2})\s*\($', core[:code.start()])
            if tranche:
                return tranche[1]
    for match in _bond_name_matches(text):
        name = match[0]
        if (re.fullmatch(r'[0-9a-f]{6,}|\d+(?:Y|D|M|亿|万|BP)', name, re.I)
                or any(k in name for k in ('票面', '发行', '到期', '余额', '明天', '今天'))
                or (('中债' in name or '中证' in name) and not _COMPLETE_BOND_NAME.fullmatch(name))):
            continue
        # 长品种名可以超过通用八字括注上限，限紧贴、以债或债券结尾的完整中文括注。
        product = re.match(r'\([\u4e00-\u9fff]{7,30}债券?\)', text[match.end():])
        if product:
            return name + product[0]
        # 数量在前、完整券码在中、末尾明示报价方向时，交易注记不属于简称。
        # 保留分层、税务和品种标记及原文证据。
        note = re.search(r'\(([\u4e00-\u9fff]{1,8})\)$', name)
        if (note and _size_first_quote(core, code)
                and not re.search(r'债|券|免|税|级|优|次|续|绿|蓝|创|乡村|碳|私募|公募|永|资本|转型|金融|扶贫|普惠|科技|支持', note[1])):
            return name[:note.start()]
        return name
    return None


def _parse_single_quote_segment(segment: str, inherited_side: str | None = None, *, assume_market: bool = False) -> tuple[dict | None, str]:
    """解析单个债券行情片段，返回 (quote_dict, 尾部附加口语文本)。"""
    broker_disp = _extract_broker(segment or '')
    # 中介名与编号前缀是装饰：先剥掉再做任何判断（方向词、尾句、是否有行情结构），展示字段 broker_raw 仍从原文取
    seg = strip_broker_decor(segment or '').strip()
    seg = '\n'.join(ln.strip() for ln in seg.splitlines())
    if not seg:
        return None, ''

    # 检查片段末尾是否跟了独立口语报价/询价行（如 "\n27有出吗", "\n2.01成交价出2k", "\n给你 2k", "\n26点1000"）
    lines = [ln.strip() for ln in seg.splitlines() if ln.strip()]
    trailing_utterances = []
    while len(lines) > 1:
        last = lines[-1]
        # 若末行不含元数据关键字且不是折行的券码/双边斜杠盘口，则判定为附加口语行
        is_meta_line = bool(re.search(r'中债|中证|票面|发行量|到期日|久期|债券余额|^\d{6,9}\.(?:SH|SZ|IB)$|/|--', last))
        if not is_meta_line and len(last) <= 45:
            trailing_utterances.insert(0, lines.pop())
        else:
            break
    core_seg = ' '.join(lines)
    body, proposal = _split_directed_proposal(core_seg)
    if proposal and body and ('/' in body or re.search(r'中债|中证|票面|估值', body)):
        core_seg = body
        trailing_utterances.insert(0, proposal)

    # 提取期限、券码、券名
    tenor_m = TENOR_TOKEN_RE.search(core_seg)
    tenor_raw = tenor_m.group(0).strip() if tenor_m else None

    code_m = BOND_CODE_FULL_RE.search(core_seg)
    if not code_m and assume_market:
        code_m = re.search(r'(?<=\()\d{6,9}(?=\)\s*[,;:、]?\s*(?:卖出|买入))', core_seg)
    if not code_m:
        code_m = re.search(r'(?<![0-9.])(\d{6,9})(?=\s+[\dA-Za-z\u4e00-\u9fff]{2,}|\s+--|\s+\d+\.\d+)', core_seg)
    bond_code, market = (None, None)
    if code_m:
        bond_code, market = split_code_market(code_m.group(0))

    work, meta = _mask_quote_metadata(core_seg)
    # 遮罩已识别的期限和券码
    if tenor_m:
        work = work.replace(tenor_m.group(0), ' ', 1)
    if code_m:
        work = work.replace(code_m.group(0), ' ', 1)

    # 提取债券简称（含可转债/科创债后缀括号如 25顺德农商二级资本债01(免)、26中建一局SCP001(科创债)、共建02优、GC厦轨01；剔除纯16进制哈希串）
    name_search = work
    for a, b, _ in reversed(_price_candidates(work)):
        name_search = name_search[:a] + ' ' * (b - a) + name_search[b:]
    bond_name = _quote_bond_name(name_search, core_seg, code_m, assume_market=assume_market)
    if bond_name:
        work = work.replace(bond_name, ' ', 1)

    if not bond_code and not bond_name:
        return None, '\n'.join(trailing_utterances)

    # R5: 段内呼喊（如 S16 "私募 ofr 亳建~"）在段内吸收，不下放口语层
    work = re.sub(r'(?<![A-Za-z])(?:ofr|offer|bid)\s+[\u4e00-\u9fff]{2,6}\s*[*~～!！]+\s*$', ' ', work, flags=re.I)

    # R5: 检查单句内嵌尾部动作（如 S14 "... 【国利】 Ofr好到1.75行权，你Bid1.82行权" 或 S09 "这个看么"），剥离并下放给口语层
    inline_tail_m = re.search(
        r'((?:(?:Ofr|Bid)\s*(?:好到|退到|改到|给到|在)|(?:你们?|您)\s*(?:Bid|Ofr)|市场成交|这俩一家的|这个看[么吗?？]|这个还继续看)[^\n]*)$',
        core_seg,
        re.I,
    )
    if inline_tail_m:
        tail_txt = inline_tail_m.group(1).strip()
        work = work.replace(inline_tail_m.group(1), ' ')
        if tail_txt:
            trailing_utterances.append(tail_txt)

    lot_source = work
    work, lot_groups = _book_lot_terms(work)
    price_plan = _market_leg_plan(work, inherited_side)
    bid_y, ofr_y = None, None
    bid_vol, ofr_vol = None, None
    bid_parts, ofr_parts = [], []
    single_tail_side = None
    quote_side = inherited_side
    # 方向来源：explicit=片段里有方向词（出/卖/要/收/买/ofr/bid）；structure=斜杠双边盘口；
    # inherited=批量表头继承；default=单边且无任何方向词，沿用历史口径按 ofr 记（下游可据此区分）
    side_source = 'inherited' if inherited_side else None

    # 先剥离紧贴价格的 (*,行权) / (* 行权) / (*,今天+0) 等括号修饰以简化双边斜杠识别
    clean_work = re.sub(r'\(\s*\*?[^()]{0,16}\)', '*', work)

    # 模式A/B：存在双边斜杠 '/'
    # 区分「价格对 2.26/2.2575* + 数量对 --/1000」与「交错式 1.87* -- / 1.85* 3000」或「2.26* 2k / 2.25* 50kw」
    unit_pat = _BOOK_UNIT
    price_tok = r'(?:--|-|Bid\*?|Ofr\*?|\d+\.\d+\*{0,2}%?|\d+\*(?!\d))'

    interleaved_m = re.search(
        rf'(?<![0-9./*])({price_tok})\s+({_BOOK_SIZE})\s*/\s*({price_tok})(?:\s+({_BOOK_SIZE}))?(?!\s*/)',
        clean_work,
        re.I,
    )
    pair_slashes = list(re.finditer(r'([^\s/]+)\s*/\s*([^\s/]+)', clean_work))

    def parse_p(tok: str | None) -> float | None:
        if not tok:
            return None
        t = tok.strip('*% ')
        if not t or t in ('-', '--') or t.lower() in ('bid', 'ofr', 'offer'):
            return None
        if re.fullmatch(r'\d+(?:\.\d+)?', t):
            v = float(t)
            return v if 0.3 <= v <= 15.0 else None
        return None

    if interleaved_m and (
        parse_p(interleaved_m.group(1)) is not None
        or parse_p(interleaved_m.group(3)) is not None
        or interleaved_m.group(1).lower().startswith('bid')
        or interleaved_m.group(3).lower().startswith('ofr')
    ):
        p1, v1, p2, v2 = interleaved_m.groups()
        bid_y = parse_p(p1)
        ofr_y = parse_p(p2)
        bid_vol, bid_parts = parse_volume_expr(v1)
        ofr_vol, ofr_parts = parse_volume_expr(v2) if v2 else (None, [])
    if bid_y is None and ofr_y is None and pair_slashes:
        # 分离式：第一个 a/b 是价格对，第二个 c/d 是数量对
        used_price_idx = None
        for idx, pm in enumerate(pair_slashes):
            left, right = pm.group(1), pm.group(2)
            lp, rp = parse_p(left), parse_p(right)
            if lp is not None or rp is not None or left.lower().startswith('bid') or right.lower().startswith('ofr'):
                # 排除大整数数量对如 1000/3000
                if (lp is not None or rp is not None) or 'bid' in left.lower() or 'ofr' in right.lower():
                    bid_y, ofr_y = lp, rp
                    used_price_idx = idx
                    break
        for idx, vm in enumerate(pair_slashes):
            if idx == used_price_idx:
                continue
            lv, lparts = parse_volume_expr(vm.group(1))
            rv, rparts = parse_volume_expr(vm.group(2))
            if lv is not None or rv is not None or '--' in vm.group(0):
                bid_vol, bid_parts = lv, lparts
                ofr_vol, ofr_parts = rv, rparts
                break
        # 特殊残缺斜杠如 "/3000(* 行权)"（左端为空）
        if bid_vol is None and ofr_vol is None:
            half_slash = re.search(rf'(?<=\s)/(\d[\d*+]*{unit_pat}?)(?![A-Za-z0-9])', clean_work, re.I)
            if half_slash:
                ofr_vol, ofr_parts = parse_volume_expr(half_slash.group(1))
        if used_price_idx is not None and len(pair_slashes) == 1 and bid_vol is None and ofr_vol is None:
            # 只在一侧明确缺盘时，才把紧随价格对的独立数量分给有价侧。
            pair = pair_slashes[used_price_idx]
            tail = clean_work[pair.end():].split()
            if tail and re.fullmatch(rf'(?:--\*?\+)?\d+(?:\.\d+)?{unit_pat}?\*?(?:\+\d+(?:\.\d+)?{unit_pat}?\*?)*', tail[0], re.I):
                if ofr_y is not None and pair[1].strip('*') in ('-', '--'):
                    ofr_vol, ofr_parts = parse_volume_expr(tail[0])
                    if ofr_vol is not None:
                        single_tail_side = 'ofr'
                elif bid_y is not None and pair[2].strip('*') in ('-', '--'):
                    bid_vol, bid_parts = parse_volume_expr(tail[0])
                    if bid_vol is not None:
                        single_tail_side = 'bid'

    # 模式C：单边行情（如 "1.72*出2200"、"--1.80请示"、"1.82 offer 1k"、"AAA 2000 1.44*"、"2.01行权 可以出2k"）
    if bid_y is None and ofr_y is None:
        # 「还能要 1000」「要 2000」：对手要买，记 bid 侧（FR-06.1）；「要吗/要不要/需要」不算方向词
        side_m = re.search(
            r'(?:(?<![A-Za-z])(ofr|offer|bid)(?![A-Za-z])|(双边))|(?<![发退需不想])(买入|卖出|出|卖|收|买|要)(?=\s*\d|请示|$)',
            clean_work,
            re.I,
        )
        detected_side = inherited_side
        if side_m:
            tok = (side_m.group(1) or side_m.group(2) or side_m.group(3)).lower()
            detected_side = 'bilateral' if tok == '双边' else ('bid' if tok == '要' else _market_side(tok))
            side_source = 'explicit'

        # 提取收益率与数量
        # 先找明确形式 "--1.80请示" 或 "1.72*出2200"
        out_combo = re.search(
            rf'(\d+\.\d+|\d{{1,2}}(?=\s*(?:%|行权|到期)))\*?%?\s*(?:行权|到期)?\s*(?:成交价)?(?:出|给|卖)\s*'
            rf'({AMOUNT_NUMBER_PATTERN}\s*{unit_pat}?)(?![A-Za-z0-9.]|,\d|\s*\+)',
            clean_work,
            re.I,
        )
        if out_combo:
            y_val = float(out_combo.group(1))
            v_val, v_parts = parse_volume_expr(out_combo.group(2))
            if detected_side is None:
                side_source = 'explicit'
            detected_side = detected_side or 'ofr'
            ofr_y = y_val if detected_side != 'bid' else None
            bid_y = y_val if detected_side == 'bid' else None
            if detected_side == 'bid':
                bid_vol, bid_parts = v_val, v_parts
            else:
                ofr_vol, ofr_parts = v_val, v_parts
        else:
            # 通用扫描片段内的小数收益率和数量
            yields_found = []
            masked_for_y = clean_work
            # 同一数量串一次性提取，含单位的加总末项不能再读作报价。
            sizes, rejected = amount_expression_spans(clean_work, domain='spot')
            if not price_plan and any(re.search(unit_pat, clean_work[a:b], re.I) for a, b in rejected):
                return None, ''
            explicit_vols = [(vv, vp) for _, _, vv, vp in sizes]
            for a, b, *_ in (*sizes, *rejected):
                masked_for_y = masked_for_y[:a] + ' ' * (b - a) + masked_for_y[b:]
            for vm in re.finditer(r'(?<![0-9.])\d{1,3}(?:,\d{3})+(?:\.\d+)?(?![\d.])', masked_for_y):
                vv, vp = parse_volume_expr(vm[0])
                if vv is not None:
                    explicit_vols.append((vv, vp))
                    masked_for_y = masked_for_y[:vm.start()] + ' ' * len(vm[0]) + masked_for_y[vm.end():]

            for ym in re.finditer(r'(?<![0-9.])(\d+\.\d+)\*{0,2}%?', masked_for_y):
                yv = float(ym.group(1))
                if 0.3 <= yv <= 15.0:
                    yields_found.append(yv)
            # 也检查 "--2.18"、显式整数行权/到期/百分号（如 "2行权"、"3到期"、"2%"）或整数 "2*"
            if not yields_found:
                int_ym = re.search(
                    r'--(\d+(?:\.\d+)?)请示'
                    r'|(?<![0-9A-Za-z.+\-])([1-9]|1[0-2])(?![0-9.])\s*(?:%\s*(?:行权|到期)?|行权|到期)'
                    r'|(?<=\s)(\d)\*(?=\s|$)',
                    masked_for_y,
                )
                if int_ym:
                    yv = float(int_ym.group(1) or int_ym.group(2) or int_ym.group(3))
                    if 0.5 <= yv <= 12.0:
                        yields_found.append(yv)

            if not explicit_vols:
                for vm in re.finditer(r'(?<![0-9.])([1-9]\d{2,5})(?![0-9.%])', masked_for_y):
                    vv = float(vm.group(1))
                    if vv >= 100:
                        explicit_vols.append((vv, [vv]))

            y_main = yields_found[-1] if len(yields_found) > 1 and '行权 ofr' in core_seg else (yields_found[0] if yields_found else None)
            v_main, vp_main = explicit_vols[0] if explicit_vols else (None, [])
            # 明示单侧报价中的小额数量。数字必须来自该行的报量位，不放宽口语数字阈值。
            if v_main is None and (inherited_side or assume_market or meta['rating_raw'] or meta['valuation_cnbd'] is not None):
                amount = re.search(r'(?<![\d.+-])(\d{1,2})\s*(kw?|ed?|w|千万|亿元?|万元?)?\*?\s*$', clean_work, re.I)
                if amount and int(amount[1]) > 0 and (
                    amount[2] or (y_main is not None and tenor_raw and side_m and code_m)
                ):
                    v_main = _table_amount(amount[1] + (amount[2] or ''), '万')
                    vp_main = [v_main] if v_main is not None else []
            if amount_only := _ONLY_AMOUNT_RE.search(core_seg):
                # 发行信息中的日期、票面、规模等数值不能充当报价。
                if re.search(r'发行规模|票面利率|债券余额', core_seg[:amount_only.start()]) and not re.search(
                    r'\d+\.\d+\*?%?\s*$', core_seg[:amount_only.start()]
                ):
                    y_main = None
                    v_main, vp_main = parse_volume_expr(amount_only[1])
            if detected_side is None:
                side_source = 'default'
            detected_side = detected_side or 'ofr'
            if detected_side == 'bid':
                bid_y, bid_vol, bid_parts = y_main, v_main, vp_main
            else:
                ofr_y, ofr_vol, ofr_parts = y_main, v_main, vp_main
            quote_side = detected_side

    # 行情快照后在时间戳右侧另附明确的单侧报价，只更新指定一侧。
    update = _TIMED_QUOTE_RE.search(core_seg)
    if update and 0.3 <= float(update[1]) <= 15.0 and (tenor_raw or meta['valuation_cnbd'] is not None):
        new_side = _market_side(update[2])
        side_source = 'explicit'
        # 仅单侧标题下的空价占位才舍弃另一侧参考价。真实双边报价仍保留对侧。
        if inherited_side == new_side and assume_market and update[3]:
            if new_side == 'bid' and bid_y is None and ofr_vol is None:
                ofr_y = None
            if new_side == 'ofr' and ofr_y is None and bid_vol is None:
                bid_y = None
        if new_side == 'bid':
            bid_y = float(update[1])
            if update[3]:
                bid_vol, bid_parts = parse_volume_expr(update[3])
        else:
            ofr_y = float(update[1])
            if update[3]:
                ofr_vol, ofr_parts = parse_volume_expr(update[3])

    if price_plan:
        quote_side = 'bilateral' if len(price_plan) > 1 else next(iter(price_plan))
        side_source = 'structure' if quote_side == 'bilateral' else side_source or 'explicit'
        det = {side: (entry or _price_result('Z')) for side, (entry, _) in price_plan.items()}
        bid_y = det['bid']['value'] if det.get('bid', {}).get('kind') == 'Y' else None
        ofr_y = det['ofr']['value'] if det.get('ofr', {}).get('kind') == 'Y' else None
        bid_vol, bid_parts = price_plan.get('bid', (None, (None, [])))[1]
        ofr_vol, ofr_parts = price_plan.get('ofr', (None, (None, [])))[1]
    if side_source is None:
        side_source = 'structure' if (bid_y is not None or ofr_y is not None or '/' in clean_work) else 'default'
    if bid_y is not None and ofr_y is not None:
        quote_side = 'bilateral'
    elif ofr_y is not None and bid_y is None:
        quote_side = 'ofr'
    elif bid_y is not None and ofr_y is None:
        quote_side = 'bid'
    else:
        quote_side = quote_side or 'bilateral'

    # 必须至少具备估值、收益率、数量或明确行情结构之一，避免把纯单行询价 "254939.SH 24镇城03 bid 2.0% 3000" 误判为市场广播行情
    has_market_structure = bool(
        tenor_raw
        or meta['valuation_cnbd'] is not None
        or meta['valuation_csi'] is not None
        or meta['coupon_pct'] is not None
        or meta['rating_raw'] is not None
        or '/' in clean_work
        or inherited_side is not None
        or assume_market
        or '请示' in core_seg
        or 'offer' in core_seg.lower()
    )
    if not has_market_structure:
        return None, ''

    primary_yield = ofr_y if ofr_y is not None else bid_y
    primary_vol = ofr_vol if ofr_vol is not None else bid_vol
    raw_p_tok = (
        f'{bid_y}/{ofr_y}' if (bid_y is not None and ofr_y is not None)
        else str(primary_yield) if primary_yield is not None else None
    )

    quote = {
        'bond_code': bond_code,
        'market': market,
        'bond_name': bond_name,
        'tenor_raw': tenor_raw,
        'exercise_flag': meta['exercise_flag'],
        'quote_side': quote_side,
        'bid_yield_pct': bid_y,
        'ofr_yield_pct': ofr_y,
        'bid_volume_wan': bid_vol,
        'ofr_volume_wan': ofr_vol,
        'bid_volume_parts_wan': bid_parts,
        'ofr_volume_parts_wan': ofr_parts,
        'yield_pct': primary_yield,
        'volume_wan': primary_vol,
        'net_price': None,
        'valuation_cnbd': meta['valuation_cnbd'],
        'valuation_csi': meta['valuation_csi'],
        'coupon_pct': meta['coupon_pct'],
        'rating_raw': meta['rating_raw'],
        'settlement_raw': meta['settlement_raw'],
        'broker_raw': meta['broker_raw'] or broker_disp,
        'price_notation': 'ABSOLUTE',
        'raw_price_token': raw_p_tok,
        'anchor_yield_pct': meta['valuation_cnbd'] or primary_yield,
        'tags': meta['tags'],
        'side_source': side_source,
        'evidence_text': core_seg,
    }
    if price_plan:
        quote['quote_side'] = 'bilateral' if len(price_plan) > 1 else next(iter(price_plan))
        _put_market_prices(quote, det)
    if lot_groups:
        _apply_book_lots(quote, lot_source, lot_groups)
    if single_tail_side:
        quote['_single_tail_side'] = single_tail_side
    if len(trailing_utterances) == 1:
        prefix, direct = _split_directed_proposal(trailing_utterances[0])
        if direct and not prefix:
            quote['_directed_proposal'] = direct
    return quote, '\n'.join(trailing_utterances)


def _same_bond_price_levels(line: str) -> list[dict]:
    """只有一个券头、每档都独立明示方向价量时，逐档解析，不把首价与末量拼成一档。"""
    if '\n' in line or len(_SIDE_WORD_RE.findall(line)) < 2:
        return []
    price, direction = r'\d{1,2}\.\d+%?', r'(?:ofr|offer|bid)'
    level = re.compile(
        rf'(?<![.\w])(?:{price}\s+{_MARKET_AMOUNT}\s+{direction}|{direction}\s+{price}\s+{_MARKET_AMOUNT}'
        rf'|{price}\s+{direction}\s+{_MARKET_AMOUNT})(?![\w.])', re.I,
    )
    matches = list(level.finditer(line))
    if len(matches) < 2:
        return []
    header = line[:matches[0].start()].strip()
    if not header or level.sub('', line[matches[0].start():]).strip(' \t,;、'):
        return []
    code = BOND_CODE_FULL_RE.search(header)
    name = next(_bond_name_matches(header), None)
    if not code and not name:
        return []
    rest = header.replace(code[0], '', 1) if code else header
    if name:
        rest = rest.replace(name[0], '', 1)
    if rest.strip(' \t()'):
        return []
    rows = []
    for match in matches:
        row, tail = _parse_single_quote_segment(header + ' ' + match[0], assume_market=True)
        if not row or tail or row['yield_pct'] is None or not row['volume_wan']:
            return []
        row['evidence_text'] = match[0]
        rows.append(row)
    return rows


def _split_same_line_multi_code_segments(row_segments: list[str]) -> tuple[list[str], set[int]]:
    """同一段里出现多个带市场后缀的完整券码（如「信唐 4) 3.74Y 102483880.IB 24上饶… 2.56 2000 出 102580580.IB 25滹沱… 2.71 2000 出」），
    且前一券之后已有自己的小数价格时，按券码拆成多段。返回 (新段列表, 拆出的后续段下标集合)。"""
    out: list[str] = []
    siblings: set[int] = set()
    code_re = re.compile(r'(?<![0-9A-Za-z])\d{6,9}\.(?:IB|SH|SZ|BJ)(?![A-Za-z])', re.I)
    for seg in row_segments:
        codes = list(code_re.finditer(seg))
        if len(codes) < 2 or len({c.group(0).upper() for c in codes}) < 2 or '\n' in seg.strip():
            out.append(seg)
            continue
        cuts = []
        for prev, cur in zip(codes, codes[1:]):
            between = seg[prev.end():cur.start()]
            if re.search(r'(?<![0-9.])\d+\.\d+(?![0-9])', between) and re.search(r'[\u4e00-\u9fffA-Za-z]{2,}', seg[cur.end():cur.end() + 24]):
                cuts.append(cur.start())
        if not cuts:
            out.append(seg)
            continue
        bounds = [0, *cuts, len(seg)]
        for k, (a, b) in enumerate(zip(bounds, bounds[1:])):
            piece = seg[a:b].strip(' \t,，;；、')
            if not piece:
                continue
            if k > 0:
                siblings.add(len(out))
            out.append(piece)
    return out, siblings


def parse_market_quotes(text: str, *, segment_log: list[dict] | None = None) -> tuple[list[dict], str]:
    """从单条或批量消息中提取全部私域行情，并返回剩余的口语议价/询价指令文本。"""
    s_raw = norm_spot_text(text).strip()
    if s_raw.lstrip().startswith('[withdraw msg]'):
        return [], s_raw
    s = strip_placeholder_noise(s_raw).strip()
    if (
        not s
        or re.search(r'(?<![A-Za-z])ref(?![A-Za-z])|REF!', s, re.I)
        or (len(s.splitlines()) == 1 and re.search(r'(?<!不)(?:撤单|撤掉|撤销|撤了|报价作废|询价作废|作废了?)(?:吧|了|哦|呀)?\s*[!！。.~～]*$', s))
    ):
        return [], s

    # 排除机器人询价单如 "... 来自华夏理财机器人" 行：先把机器人询价行抽出来留给会话询价解析
    lines = s.splitlines()
    kept_lines = []
    extra_utterances = []
    for ln in lines:
        if '理财机器人' in ln or re.match(r'^\s*(?:1\.(?!\d+\s*[YDyd])(?=\d{6,9}|我方|本方)|2\.1[:：]|[（(]\d+\s*本方?[)）])', ln):
            extra_utterances.append(ln)
        else:
            kept_lines.append(ln)
    s_clean = '\n'.join(kept_lines).strip()
    if not s_clean:
        return [], '\n'.join(extra_utterances)

    discount_quotes = _parse_discount_quote_list(s_clean)
    if discount_quotes:
        if segment_log is not None:
            for idx_q, dq in enumerate(discount_quotes):
                segment_log.append({'line_no': idx_q + 1, 'text': dq.get('evidence_text') or '', 'span': None, 'status': 'PARSED', 'quote_index': idx_q})
        return discount_quotes, '\n'.join(extra_utterances)

    pledge_quotes = _parse_repo_pledge_quotes(s_clean)
    if pledge_quotes:
        if segment_log is not None:
            for idx_q, pq in enumerate(pledge_quotes):
                segment_log.append({'line_no': idx_q + 1, 'text': pq.get('evidence_text') or '', 'span': None, 'status': 'PARSED', 'quote_index': idx_q})
        return pledge_quotes, '\n'.join(extra_utterances)

    tabular = _parse_tabular_quotes(s_clean, remainder=extra_utterances)
    if tabular is not None:
        if segment_log is not None:
            for idx_q, tq in enumerate(tabular):
                segment_log.append({'line_no': idx_q + 1, 'text': tq.get('evidence_text') or '', 'span': None, 'status': 'PARSED', 'quote_index': idx_q})
        return tabular, '\n'.join(extra_utterances)

    # 中介名/编号前缀不参与切分与方向头判断：先做等长剥离，再在剥离后的文本上匹配锚点，按同一下标切原文
    s_dec = strip_broker_decor(s_clean)
    if len(s_dec) != len(s_clean):
        s_dec = s_clean
    levels = _same_bond_price_levels(s_dec)
    if levels:
        if segment_log is not None:
            for index, row in enumerate(levels):
                segment_log.append({'line_no': 1, 'text': row['evidence_text'], 'span': None,
                                    'status': 'PARSED', 'quote_index': index})
        return levels, '\n'.join(extra_utterances)

    # 检测全局方向前缀（如 "ofr:", "请示ofr*~", "今日二级OFR:", "【国利】ofr", "OFR", "bid"）
    inherited_side = None
    head_m = re.match(r'^\s*(?:今日(?:二级)?\s*)?(?:请示\s*)?(ofr|offer|bid)\s*[*~:：]*\s*', s_dec, re.I)
    if head_m:
        inherited_side = 'ofr' if head_m.group(1).lower() in ('ofr', 'offer') else 'bid'

    # 多券切分锚点：
    # 1) 显式方向前缀 + 期限 / 券名（如 "Ofr 25厦港务MTN004...", "双边 26光大控股MTN002...", "暗盘 1.55Y+N...", "OFR 0.37Y..."）
    # 2) 期限 token 开头（如 "1.65Y + 2Y 032400991.IB...", "348D 112611015...", "行权2.29Y 25华建02..."）
    # 3) "2.17%行权 ofr 258388..." 价格前置多券列表
    # 4) 按行独立无期限简短 offer 行（如批量语料 #27 "26国安实业MTN001，2.36 offer\n4k 281972.SH..."）
    independent = _independent_market_lines(s_clean)
    qs_m = re.match(r'^\s*请示ofr\*~\s*', s_dec, re.I)
    if independent:
        row_segments, inherited_side = independent
    elif inherited_side and '\n' in s_clean and not TENOR_TOKEN_RE.search(s_clean):
        row_segments = [ln.strip() for ln in s_clean.splitlines() if ln.strip()]
    elif re.search(r'\d+\.\d+%?(?:行权)?\s+ofr\s+\d{6,9}\s+', s_dec, re.I):
        starts = [m.start() for m in re.finditer(r'\d+\.\d+%?(?:行权)?\s+ofr\s+\d{6,9}\s+', s_dec, re.I)]
        row_segments = [s_clean[a:b].strip() for a, b in zip(starts, starts[1:] + [len(s_clean)])]
        inherited_side = 'ofr'
    elif qs_m:
        body = s_clean[qs_m.end():]
        # 逐个券名/期限切分：期限+券码+券名 或 2位年份开头券名 + 价格 + 量
        anchor_re = re.compile(
            r'(?:' + TENOR_TOKEN_RE.pattern + r'\s+\d{6,9}(?:\.[A-Za-z]{2})?\s+\S+|(?<![0-9A-Za-z.])2[3-6][\u4e00-\u9fff]{2,12}(?:MTN|PPN|SCP|Y|K|G)?\d{0,4}[A-Z]?(?=\s+\d+\.\d+))'
        )
        starts = [m.start() for m in anchor_re.finditer(body)]
        row_segments = [body[a:b].strip() for a, b in zip(starts, starts[1:] + [len(body)])] if starts else [s_clean]
        inherited_side = 'ofr'
    else:
        anchor_re = re.compile(
            r'(?:(?<=\s)|^)(?:'
            r'(?:(?:双边|暗盘|Ofr|OFR|Bid)\s+)?(?:行权\s*)?' + TENOR_TOKEN_RE.pattern
            + r'(?=\s+(?:\d{6,9}|[0-9]{2}[\u4e00-\u9fff]|[\u4e00-\u9fff]{2,6}(?:KV|KY|YK|\d{0,3}优)|G[A-Z]?\d|新建元))'
            r'|(?:双边|暗盘|Ofr|OFR|Bid)\s+(?=[0-9]{2}[\u4e00-\u9fff]{2,16}(?:MTN|PPN|SCP|CP|CD|GN|[0-9])\S*\s+\d{6,9})'
            r')'
        )
        matches = list(anchor_re.finditer(s_dec))
        if len(matches) >= 2:
            starts = [m.start() for m in matches]
            row_segments = [s_clean[a:b].strip() for a, b in zip(starts, starts[1:] + [len(s_clean)])]
        elif len(matches) == 1:
            prefix = s_clean[:matches[0].start()].strip()
            prefix_dec = strip_broker_decor(prefix).strip()
            if prefix_dec and not re.fullmatch(r'(?:今日(?:二级)?\s*)?(?:请示\s*)?(?:ofr|offer|bid|MTN|暗盘|双边)\s*[*~:：]*', prefix_dec, re.I):
                extra_utterances.insert(0, prefix)
            row_segments = [s_clean[matches[0].start():].strip()]
        else:
            # 无期限的按行简短行情（如批量语料 #27）
            if any(re.search(r'(?<![A-Za-z])offer(?![A-Za-z])|(?<![A-Za-z])ofr(?![A-Za-z]).*\d+\.\d+|\d+\.\d+.*(?<![A-Za-z])offer(?![A-Za-z])', ln, re.I) for ln in kept_lines) and len(kept_lines) >= 3:
                row_segments = [ln.strip() for ln in kept_lines if ln.strip()]
                inherited_side = inherited_side or 'ofr'
            else:
                row_segments = [s_clean]

    quotes = []
    search_cursor = 0
    row_segments, split_siblings = _split_same_line_multi_code_segments(row_segments)
    for seg_idx, seg in enumerate(row_segments, 1):
        seg_side = inherited_side
        seg_dec = strip_broker_decor(seg).strip()
        local_head = re.match(r'^(双边|ofr|bid)\s+', seg_dec, re.I)
        if local_head:
            tok = local_head.group(1).lower()
            seg_side = 'bilateral' if tok == '双边' else ('ofr' if tok == 'ofr' else 'bid')
        pos = s.find(seg, search_cursor)
        seg_span = (pos, pos + len(seg)) if pos >= 0 else None
        if pos >= 0:
            search_cursor = pos + len(seg)
        q, tail = _parse_single_quote_segment(
            seg, seg_side, assume_market=bool(independent) or (seg_idx - 1) in split_siblings,
        )
        if q is not None:
            if (
                independent
                and (re.search(r'--\s*/\s*--', seg) or (not q.get('bond_code') and not seg_side))
                and q['yield_pct'] is None
                and q['volume_wan'] is None
                and not q.get('market_prices')
            ):
                if segment_log is not None:
                    segment_log.append({'line_no': seg_idx, 'text': seg, 'span': seg_span, 'status': 'IGNORED', 'quote_index': None})
                continue
            q_idx = len(quotes)
            quotes.append(q)
            if segment_log is not None:
                segment_log.append({'line_no': seg_idx, 'text': seg, 'span': seg_span, 'status': 'PARSED', 'quote_index': q_idx})
            if tail:
                extra_utterances.append(tail)
        else:
            extra_utterances.append(seg)
            if segment_log is not None:
                has_bond = bool(BOND_CODE_FULL_RE.search(seg) or BOND_NAME_QUOTE_RE.search(seg))
                has_num = bool(re.search(r'\d+\.\d+', seg))
                st = 'RESIDUAL' if (len(row_segments) >= 2 and has_bond and has_num) else 'IGNORED'
                segment_log.append({'line_no': seg_idx, 'text': seg, 'span': seg_span, 'status': st, 'quote_index': None})

    return quotes, '\n'.join(
        u.strip() for u in (strip_broker_decor(x) for x in extra_utterances) if u.strip()
    ).strip()
