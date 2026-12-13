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

from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import re
import unicodedata

FULLWIDTH_MAP = str.maketrans('０１２３４５６７８９．％＋－−：，；（）～', '0123456789.%+--:,;()~')

BOND_CODE_FULL_RE = re.compile(
    r'(?<![0-9A-Za-z])(\d{6,9})\.(IB|SH|SZ|BJ)(?:\([^()\s]{1,6}\))?(?![A-Za-z])',
    re.I,
)
BOND_NAME_NO_YEAR_PAT = r'[\u4e00-\u9fff]{2,6}(?:KV|KY|YK|\d{0,3}优)\d{0,3}'
BOND_NAME_QUOTE_RE = re.compile(
    r'(?:[0-9]{2}[\u4e00-\u9fffA-Za-z]{1,18}[0-9A-Za-z]{0,10}(?:\([^()\s]{1,8}\)){0,2}'
    r'|' + BOND_NAME_NO_YEAR_PAT +
    r'|G[A-Z]?\d{0,2}[\u4e00-\u9fffA-Za-z0-9]{2,10}'
    r'|新建元\d+[A-Z]?)'
)
TENOR_TOKEN_RE = re.compile(
    r'(?<![0-9A-Za-z.])(?:\d+(?:\.\d+)?\s*[YDyd](?:\s*\(\s*休\s*\d+\s*\))?(?:\s*\+\s*(?:N|NY|\d+(?:\.\d+)?\s*[YDyd])(?:\s*\(\s*休\s*\d+\s*\))?)?(?:\s*\(\s*休\s*\d+\s*\))?)(?![0-9A-Za-z])'
)
RATING_TOKEN_RE = re.compile(
    r'(?<![A-Za-z0-9])(?:AAA|AA\+|AA-|AA|A\+|A-1|A)(?:\s*/\s*(?:AAA|AA\+|AA-|AA|A\+|A-1|--|-))?(?![A-Za-z0-9])'
)
SETTLEMENT_DATE_TOKEN_RE = re.compile(
    r'(?<![0-9.])'
    r'(?:'
    r'\d{4}[-/.](?:1[0-2]|0?[1-9])[-/.](?:3[01]|[12]\d|0?[1-9])(?:\s*\+\s*\d+)?'
    r'|(?:1[0-2]|0?[1-9])\.(?:3[01]|[12]\d|0?[1-9])\s*(?:\+\s*\d+|交易所)'
    r'|(?:1[0-2]|0?[1-9])月(?:3[01]|[12]\d|0?[1-9])日(?:\s*(?:\+\s*\d+|交易所))?'
    r')'
    r'(?![0-9A-Za-z.%])'
)
SETTLEMENT_TOKEN_RE = re.compile(
    r'(?<![0-9.])'
    r'(?:'
    r'\d{4}[-/.](?:1[0-2]|0?[1-9])[-/.](?:3[01]|[12]\d|0?[1-9])(?:\s*\+\s*\d+)?'
    r'|(?:1[0-2]|0?[1-9])\.(?:3[01]|[12]\d|0?[1-9])\s*(?:\+\s*\d+|交易所)'
    r'|(?:1[0-2]|0?[1-9])月(?:3[01]|[12]\d|0?[1-9])日(?:\s*(?:\+\s*\d+|交易所))?'
    r'|(?:(?:交割|清算|结算)\s*[:：]?\s*)(?:1[0-2]|0?[1-9])\.(?:3[01]|[12]\d|0?[1-9])'
    r'|(?:1[0-2]|0?[1-9])\.(?:3[01]|[12]\d|0?[1-9])(?=\s*(?:交割|清算|结算))'
    r'|(?:今天|明天)\s*\+\s*\d+'
    r'|[Tt]\s*\+\s*\d+'
    r')'
    r'(?![0-9A-Za-z.%])'
    r'|(?<!估值)(?<!估值\s)(?<![0-9A-Za-z.+\-*])\+\d{1,2}(?![0-9.]|bp|BP)'
)
EXPLICIT_INTEGER_YIELD_RE = re.compile(
    r'(?<![0-9A-Za-z.+\-])([1-9]|1[0-2])(?![0-9.])\s*(?:%\s*(行权|到期)?|(行权|到期))'
)
BROKER_NAMES = ('国利', '平安', '上田八木', '上田', '信唐', '利顺', '国际', '中诚', 'tullett')
# 中介/经纪商名称及其编号前缀（「【国利】」「信唐 1)」「… 平安」）对解析判断没有意义：所有判断前一律当装饰剥离。
# 只剥独立出现的名称（前后不紧邻汉字/字母）和【】标签，避免误伤「中诚汇鑫15」这类以中介同名词开头的账户名。
_BROKER_NAME_ALT = '上田八木|上田|国利|国际|中诚|平安|利顺|信唐|tullett'
BROKER_DECOR_RE = re.compile(
    r'【\s*(?:' + _BROKER_NAME_ALT + r')\s*】'
    r'|(?<![0-9A-Za-z\u4e00-\u9fff])(?:' + _BROKER_NAME_ALT + r')(?![A-Za-z\u4e00-\u9fff])',
    re.I,
)
_LEADING_LEG_NO_RE = re.compile(r'^(\s*)\d{1,2}\s*[)）]')


def strip_broker_decor(text: str, *, drop_leg_no: bool = True) -> str:
    """把中介名与中介编号前缀替换成等长空格（保持下标对齐）。drop_leg_no=True 时同时去掉行首的「1)」单条编号。"""
    if not text:
        return text
    out_lines = []
    for line in str(text).split('\n'):
        had_broker = bool(BROKER_DECOR_RE.search(line))
        line2 = BROKER_DECOR_RE.sub(lambda m: ' ' * len(m.group(0)), line)
        if drop_leg_no and had_broker:
            line2 = _LEADING_LEG_NO_RE.sub(lambda m: m.group(1) + ' ' * (len(m.group(0)) - len(m.group(1))), line2)
        out_lines.append(line2)
    return '\n'.join(out_lines)

SPOT_VOL_UNITS = {
    'k': Decimal('1000'),
    'kw': Decimal('1000'),
    '千万': Decimal('1000'),
    'e': Decimal('10000'),
    'ed': Decimal('10000'),
    '亿': Decimal('10000'),
    '亿元': Decimal('10000'),
    'w': Decimal('1'),
    '万': Decimal('1'),
    '万元': Decimal('1'),
}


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
    """解析现券数量表达式（如 '2000', '2k', '1e', '1000*+4000*', '--*+3000*+5000(*,换券)'），返回(总万元, 分笔列表)。"""
    s = norm_spot_text(expr).strip()
    if not s or re.fullmatch(r'[-*+\s()（）,，行权到期换券今天明天ocoOCO0-1]+', s) and not re.search(r'[1-9]\d*', s):
        if re.fullmatch(r'0', s):
            return 0.0, [0.0]
        return None, []

    # 剥离括号附注如 (*,行权)、(*,换券)、(*,今天+1)
    cleaned = re.sub(r'\(\s*\*?[^()]*\)', '', s)
    cleaned = cleaned.replace('*', '').strip()
    if '+' in cleaned and not re.search(r'[T今明后]\s*\+\s*[01]', s):
        raw_parts = [p.strip() for p in cleaned.split('+') if p.strip()]
        parts = []
        for p in raw_parts:
            if p in ('-', '--', ''):
                continue
            val = parse_single_volume(p)
            if val is None and re.fullmatch(r'[1-9]\d?', p):
                val = float(p)
            if val is not None and val > 0:
                parts.append(val)
        if parts:
            # 处理简写如 "2+2" / "2+1" / "3+5"（每份代表1000万）
            if all(p < 50 for p in parts):
                parts = [p * 1000.0 for p in parts]
            return float(sum(parts)), parts
        return None, []

    val = parse_single_volume(cleaned)
    if val is None:
        return None, []
    return val, [val]


def parse_single_volume(token: str) -> float | None:
    s = token.strip().replace(',', '')
    if not s or s in ('-', '--'):
        return None
    m = re.fullmatch(r'(\d+(?:\.\d+)?)\s*(kw|k|ed|e|w|千万|亿元|万元|亿|万)?\+?', s, re.I)
    if not m:
        return None
    num = Decimal(m.group(1))
    unit = (m.group(2) or '').lower()
    if unit:
        factor = SPOT_VOL_UNITS.get(unit, Decimal('1'))
        return float(num * factor)
    # 无单位纯数字：现券默认万元（常见 500 ~ 500000，或 0 表示撤单）
    if num == 0:
        return 0.0
    if '.' in m.group(1) and not m.group(1).endswith('.00'):
        return None
    if num >= 50:
        return float(num)
    return None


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


def _parse_ref_date_and_year(message_time: str | None) -> tuple[date, int]:
    """从 message_time 提取参考公历日期与参考年份；若无有效日期则取当天自然日（date.today()）。"""
    today_dt = datetime.now().date()
    if not message_time:
        return today_dt, today_dt.year
    s = str(message_time).strip()
    m = re.match(r'^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})', s)
    if m:
        yr, mo, dy = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if yr >= 2000:
            try:
                return date(yr, mo, dy), yr
            except ValueError:
                return today_dt, yr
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


def extract_price_form_token(
    text: str,
    *,
    anchor_net: float | None = None,
    anchor_full: float | None = None,
) -> dict | None:
    """抽取显式净价/全价关键字报价（如 '净价99.11'、'99.11净价'、'全价102.83'、'102.83全价'、'83全价bid'）。

    若文本不含『净价』或『全价』关键字（如 '80 bid'），返回 None（按默认『收益率』逻辑处理）。
    """
    if not text or ('净价' not in text and '全价' not in text):
        return None

    def _resolve_clean_dirty_shorthand(digits_s: str, anchor: float | None) -> float:
        frac = Decimal(digits_s) / (Decimal(10) ** len(digits_s))
        if anchor is not None and 50.0 <= float(anchor) <= 200.0:
            anc_d = Decimal(str(anchor))
            base = int(anc_d)
            cands = [Decimal(base + d) + frac for d in (-1, 0, 1) if base + d >= 50]
            return float(min(cands, key=lambda c: abs(c - anc_d)))
        return float(Decimal(100) + frac)

    for form, kw, anc in (('全价', '全价', anchor_full), ('净价', '净价', anchor_net)):
        m = re.search(rf'{kw}\s*[:：]?\s*(\d+\.\d+)|(?<![0-9.])(\d+\.\d+)\s*{kw}', text)
        if m:
            raw_num = m.group(1) or m.group(2)
            return {
                'price_form': form,
                'value': float(raw_num),
                'raw_token': m.group(0).strip(),
                'span': m.span(),
                'is_shorthand': False,
            }
        ms = re.search(rf'{kw}\s*[:：]?\s*(\d{{2}})(?![0-9.])|(?<![0-9.])(\d{{2}})\s*{kw}', text)
        if ms:
            dtok = ms.group(1) or ms.group(2)
            return {
                'price_form': form,
                'value': _resolve_clean_dirty_shorthand(dtok, anc),
                'raw_token': ms.group(0).strip(),
                'span': ms.span(),
                'is_shorthand': True,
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
        disp = f'{v:g}全价' if isinstance(v, (int, float)) else None
        return '全价', v, disp
    if price_form == '净价' or (net_price is not None and yield_pct is None):
        v = net_price
        disp = f'净价{v:g}' if isinstance(v, (int, float)) else None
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
    if re.match(r'^(?:\d{4}[-/.]\d{1,2}[-/.]\d{1,2}|\d{1,2}\.\d{1,2}|\d{1,2}月\d{1,2}日)\+\d+$', tok):
        return '日期+x'
    if re.match(r'^[Tt]\+\d+$', tok):
        return 'T+x'
    if re.match(r'^(?:今天|明天)?\+\d+$', tok):
        return '+x'
    if re.match(r'^(?:\d{4}[-/.]\d{1,2}[-/.]\d{1,2}|\d{1,2}\.\d{1,2}(?:交易所)?|\d{1,2}月\d{1,2}日(?:交易所)?)$', tok):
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
        r'^(?:(1[0-2]|0?[1-9])\.(3[01]|[12]\d|0?[1-9])|(1[0-2]|0?[1-9])月(3[01]|[12]\d|0?[1-9])日)(?:\+(\d{1,3})|交易所)?$',
        tok,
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

    rel_m = re.match(r'^(今天|明天|[Tt])?\+(\d{1,3})$', tok)
    if rel_m:
        head = (rel_m.group(1) or '').upper()
        base_shift = 1 if head == '明天' else 0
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
            'settlement_raw': tok,
            'settlement_form': s_form,
            'settlement_date_short': f'{delivery_dt.month}.{delivery_dt.day:02d}',
            'settlement_date_display': f'{delivery_dt.month}月{delivery_dt.day}日',
            'clearing_offset_days': offset_days,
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


def _our_institution_tier(name: str | None) -> int:
    """分级判定买/卖方本方归属优先级：
    - 0：明确外部机构（含同业银行理财、证券/基金/期货/银行/保险/租赁等）
    - 2：强本方标识（华夏理财 / 中国理财 / XX理财 / 【】 / 独立『华夏』『中国』）
    - 1：未命中外部排除的本方受托信托/专户弱标识
    """
    s = (_clean_party_institution(name) or '').strip()
    if not s:
        return 0
    if any(
        ex in s
        for ex in (
            '中国人寿', '中国银行', '中国建设', '中国工商', '中国农业', '中国民生',
            '中国光大', '中国平安', '中国信达', '中国华融', '中国东方', '中国长城',
            '中国银河', '中国国际金融', '中国外贸金融',
        )
    ):
        return 0
    if any(
        peer in s
        for peer in (
            '招银', '兴银', '信银', '建信理财', '工银', '中银', '农银', '交银理财',
            '邮银', '中邮理财', '光大理财', '平安理财', '民生理财', '浦银', '苏银',
            '南银', '宁银', '杭银', '徽银', '上银', '北银', '渤银', '恒丰理财',
        )
    ):
        return 0
    has_strong_our_brand = any(k in s for k in ('华夏理财', '中国理财'))
    if not has_strong_our_brand and any(ext in s for ext in ('证券', '基金', '期货', '银行', '保险', '租赁')):
        return 0
    if has_strong_our_brand or any(k in s for k in ('XX理财', '【】')) or re.search(r'(?:^|[,，\s/])(?:华夏|中国|中国理)(?:$|[,，\s/])', s):
        return 2
    if any(
        k in s
        for k in (
            '中诚信托', '外贸信托', '西藏信托', '中信信托', '华润信托', '百瑞信托',
            '粤财信托', '建信信托', '交银国信', '耀世', '汇鑫', '信诺', '瑞诚',
            '班公', '如意宝', '聚鑫', '丰兴', '中诚', '外贸', '西藏', '诺德', '东兴',
        )
    ):
        return 1
    return 0


def _is_our_institution_name(name: str | None) -> bool:
    """判定成交单买/卖方是否为本方（华夏理财 / 中国理财 / 本方受托信托资管户），排除外部银行理财/券商/基金等外部机构。"""
    return _our_institution_tier(name) > 0


def _resolve_deal_counterparty(seller_raw: str | None, buyer_raw: str | None, our_dir: str | None, broker_raw: str | None = None) -> str | None:
    seller = _clean_party_institution(seller_raw)
    buyer = _clean_party_institution(buyer_raw)
    s_tier = _our_institution_tier(seller)
    b_tier = _our_institution_tier(buyer)
    if our_dir == 'bid' and seller and (s_tier == 0 or s_tier < b_tier):
        return seller
    if our_dir == 'ofr' and buyer and (b_tier == 0 or b_tier < s_tier):
        return buyer
    if seller and s_tier == 0:
        return seller
    if buyer and b_tier == 0:
        return buyer
    return broker_raw


def parse_deal_tickets(text: str) -> tuple[list[dict], str]:
    """解析正式成交明细、单券汇总成交单及机器人首次/二次确认单，返回 (deals, 剩余未消费文本)。"""
    s = strip_placeholder_noise(norm_spot_text(text))
    deals = []
    consumed_spans = []

    # 1. 机器人结构化 DONE 确认单：债券代码:xxx 债券名称:xxx 金额:xxx 价格:xxx 交易方向:bid DONE...
    robot_re = re.compile(
        r'(?:（(首次成交确认|二次成交确认)）\s*)?(?:[^\n]*机器人\s*)?'
        r'债券代码\s*[:：]\s*([0-9A-Za-z.]+)\s+债券名称\s*[:：]\s*(\S+)\s+'
        r'金额\s*[:：]\s*(\d+(?:\.\d+)?)\s+价格\s*[:：]\s*(\d+(?:\.\d+)?)\s+'
        r'交易方向\s*[:：]\s*(bid|ofr)\s+DONE[^\n]*',
        re.I,
    )
    for m in robot_re.finditer(s):
        stage_raw, code_tok, bname, vol_raw, price_raw, side = m.groups()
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
            party_m = re.search(r'([^\s,，;；:：]+)\s*出给\s*([^\s,，;；]+)', tail)
            if party_m:
                robot_cp = _resolve_deal_counterparty(party_m.group(1), party_m.group(2), side.lower())
        deals.append({
            'confirmation_stage': stage,
            'broker_raw': None,
            'leg_no': None,
            'tenor_raw': None,
            'bond_code': code,
            'market': mkt,
            'bond_name': bname,
            'yield_pct': float(price_raw),
            'exercise_flag': None,
            'is_exercise': None,
            'net_price': None,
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
    if '单券汇总' in s and not s.lstrip().startswith('[withdraw msg]'):
        summary_re = re.compile(
            r'(\d{6,9}(?:\.[A-Za-z]{2})?)\s+(\S+)\s+(\d+(?:\.\d+)?)%?(行权|到期)?\s*(买入|卖出|bid|ofr)\s*(\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)?)(?![A-Za-z0-9])',
            re.I,
        )
        for m in summary_re.finditer(s):
            code, mkt = split_code_market(m.group(1))
            vol, _ = parse_volume_expr(m.group(6))
            side_tok = m.group(5).lower()
            our_d = 'bid' if side_tok in ('买入', 'bid') else 'ofr'
            ex_f = m.group(4)
            deals.append({
                'confirmation_stage': 'summary_ticket',
                'broker_raw': None,
                'leg_no': None,
                'tenor_raw': None,
                'bond_code': code,
                'market': mkt,
                'bond_name': m.group(2),
                'yield_pct': float(m.group(3)),
                'exercise_flag': ex_f,
                'is_exercise': True if ex_f == '行权' else (False if ex_f == '到期' else None),
                'net_price': None,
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

    # 3. 经纪商 / 自谈正式成交明细（含 "出给" 或 "【经纪商】...行权/体积/交割"）
    # 注意若同一行后半段拼接了 "暗盘 4.47Y+N ..."（如 G626），先在 "暗盘" 处截断
    for line_match in re.finditer(r'[^\n]+', s):
        line_start, line_end = line_match.span()
        if any(a <= line_start and line_end <= b for a, b in consumed_spans):
            continue
        line = line_match.group(0)
        if line.lstrip().startswith('[withdraw msg]'):
            continue
        dark_split = re.search(r'\s+暗盘\s+(?=\d)', line)
        effective_line = line[:dark_split.start()] if dark_split else line
        eff_end = line_start + len(effective_line)

        has_chugei = '出给' in effective_line
        # 中介名不参与判断：先剥掉中介名再看是否有「编号)」单腿前缀（「信唐 1)」与「1)」结论相同，「【国利】」本身不再使一行成为成交单候选）
        decision_line = strip_broker_decor(effective_line, drop_leg_no=False)
        broker_head = re.match(r'^\s*\d{1,2}\s*[)）]', decision_line)
        broker_disp_m = re.match(r'^\s*(?:【(国利|平安|上田|信唐|利顺|国际)】|(信唐|国利|平安|上田|利顺)\s+\d+\))', effective_line)
        numbered_deal = re.match(r'^\s*\d+\)\s*(?:买入|卖出)', decision_line)
        if not (has_chugei or broker_head or numbered_deal):
            continue
        # 任何贴格式化行情报价的行（无『出给』且带中债/中证/估值/票面/久期/双边斜杠盘口）绝不可能是正式成交单
        if not has_chugei and re.search(r'中债|中证|估值|票面|久期|发行量|发行规模|债券余额|--\s*/|/\s*--', effective_line):
            continue
        # 必须包含券码与价格，避免误伤普通闲聊
        code_m = re.search(r'(?<![0-9])(\d{6,9})(?:\.(IB|SH|SZ|BJ))?(?![0-9])', effective_line, re.I)
        if not code_m:
            continue

        code, mkt = split_code_market(code_m.group(0))
        broker = None
        if broker_disp_m:
            broker = broker_disp_m.group(1) or broker_disp_m.group(2)
        else:
            broker = _extract_broker(effective_line)

        leg_m = re.search(r'(?:^|】|\s)(\d+)\)\s*', effective_line[:code_m.start()])
        leg_no = int(leg_m.group(1)) if leg_m else None

        tenor_m = TENOR_TOKEN_RE.search(effective_line[:code_m.end() + 30])
        tenor_raw = tenor_m.group(0).strip() if tenor_m else None

        after_code = effective_line[code_m.end():].strip()
        # 券名在 code 之后（紧邻第一个非空 token，排除私募债标签）
        name_m = re.match(r'^([^\s,，]+)', after_code)
        bond_name = name_m.group(1) if name_m else None
        rest = after_code[name_m.end():].strip() if name_m else after_code
        rest = re.sub(r'^(?:私募债|公募债|小公募|公募|私募)\s+', '', rest)

        net_m = re.search(r'净价\s*[:：]?\s*(\d+\.\d+)|(?<![0-9.])(\d+\.\d+)\s*净价', rest)
        net_price = float(net_m.group(1) or net_m.group(2)) if net_m else None
        full_m = re.search(r'全价\s*[:：]?\s*(\d+\.\d+)|(?<![0-9.])(\d+\.\d+)\s*全价', rest)
        full_price = float(full_m.group(1) or full_m.group(2)) if full_m else None

        # 优先定位并遮罩交割日期（如 12.23+0 / 12.23+1 / +1/12.09+0 / 12月16日+0 / 12.03交易所），防止将 12.23 误识别为小数收益率
        prefixed_date_m = re.search(
            r'(?:(?<![0-9A-Za-z.])\+[01]\s*/\s*)?(' + SETTLEMENT_DATE_TOKEN_RE.pattern + r')',
            rest,
        )
        if prefixed_date_m:
            settle_m = prefixed_date_m
            settlement_raw = re.sub(r'\s+', '', prefixed_date_m.group(1)).upper()
        else:
            settle_m = SETTLEMENT_TOKEN_RE.search(rest)
            settlement_raw = re.sub(r'\s+', '', settle_m.group(0)).upper() if settle_m else None
        rest_for_pv = rest
        if settle_m:
            rest_for_pv = (
                rest_for_pv[:settle_m.start()]
                + ' ' * (settle_m.end() - settle_m.start())
                + rest_for_pv[settle_m.end():]
            )
        rest_for_pv = re.sub(r'净价\s*[:：]?\s*\d+\.\d+|\d+\.\d+\s*净价|全价\s*[:：]?\s*\d+\.\d+|\d+\.\d+\s*全价', ' ', rest_for_pv)
        chugei_cut = re.search(r'[^\s,，]+(?:\s+[A-Z0-9]{4,10})?\s+出给\s+', rest_for_pv)
        if chugei_cut:
            rest_for_pv = rest_for_pv[:chugei_cut.start()]

        price_m = re.search(
            r'(?<![0-9.])(\d+\.\d+|\d{1,2}(?=\s*(?:%|行权|到期)))%?\s*(行权|到期)?',
            rest_for_pv,
        )
        if not price_m:
            price_m = re.search(
                r'(?<![0-9.])([1-9])(?=\s+(?:\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)(?![A-Za-z0-9])|\d{2,}(?![A-Za-z0-9.])))\s*(行权|到期)?',
                rest_for_pv,
                re.I,
            )
        yield_pct = float(price_m.group(1)) if price_m else None
        ex_flag = (price_m.group(2) if price_m else None) or (
            '行权' if '行权' in rest_for_pv else ('到期' if '到期' in rest_for_pv else None)
        )

        after_price_no_net = rest_for_pv[price_m.end():] if price_m else rest_for_pv
        vol_wan = None
        last_vol_end = 0
        for vol_m in re.finditer(
            r'(?<![0-9.])(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)\s*(kw|k|ed|e|w|千万|亿元|万元|亿|万)?(?![A-Za-z0-9.%])',
            after_price_no_net,
            re.I,
        ):
            cand_v, _ = parse_volume_expr(vol_m.group(0))
            if cand_v is not None:
                vol_wan = cand_v
                last_vol_end = vol_m.end()
                break

        # 纯日期交割兜底：若在量之后、卖方『出给』之前存在纯 MM.DD（如 12.10），识别为纯日期清算日
        if settlement_raw is None and last_vol_end > 0:
            pure_md_m = re.search(
                r'(?<![0-9.])((?:1[0-2]|0?[1-9])\.(?:3[01]|[12]\d|0[1-9]))(?![0-9A-Za-z.%])',
                after_price_no_net[last_vol_end:],
            )
            if pure_md_m:
                settlement_raw = pure_md_m.group(1)

        seller_raw, buyer_raw = None, None
        chugei_m = re.search(r'([^\s,，]+(?:\s+[A-Z0-9]{4,10})?)\s+出给\s+([^\n,，]+)', effective_line)
        if chugei_m:
            seller_raw = chugei_m.group(1).strip()
            buyer_raw = chugei_m.group(2).strip()
            buyer_raw = re.sub(r'\s+(?:净价|全价).*$', '', buyer_raw).strip()

        buyer_tier = _our_institution_tier(buyer_raw)
        seller_tier = _our_institution_tier(seller_raw)
        our_dir = None
        if re.search(r'(?<!不)买入', effective_line):
            our_dir = 'bid'
        elif re.search(r'(?<!不)卖出', effective_line):
            our_dir = 'ofr'
        elif buyer_tier > seller_tier:
            our_dir = 'bid'
        elif seller_tier > buyer_tier:
            our_dir = 'ofr'
        elif re.search(r'(?<!不)出\s*$', effective_line):
            our_dir = 'ofr'

        if (yield_pct is not None or net_price is not None or full_price is not None) and vol_wan is not None and (
            has_chugei or numbered_deal or (broker_head and settlement_raw is not None)
        ):
            cp_name = _resolve_deal_counterparty(seller_raw, buyer_raw, our_dir, broker_raw=None)
            p_form, _p_val, p_disp = format_deal_price_display(yield_pct, net_price=net_price, full_price=full_price)
            deals.append({
                'confirmation_stage': 'broker_ticket',
                'broker_raw': broker,
                'leg_no': leg_no,
                'tenor_raw': tenor_raw,
                'bond_code': code,
                'market': mkt,
                'bond_name': bond_name,
                'yield_pct': yield_pct,
                'exercise_flag': ex_flag,
                'is_exercise': True if ex_flag == '行权' else (False if ex_flag == '到期' else None),
                'net_price': net_price,
                'full_price': full_price,
                'price_form': p_form,
                'price_display': p_disp,
                'volume_wan': vol_wan,
                'settlement_raw': settlement_raw,
                'clearing_time': settlement_raw,
                'seller_raw': _clean_party_institution(seller_raw) or seller_raw,
                'buyer_raw': _clean_party_institution(buyer_raw) or buyer_raw,
                'counterparty_name': cp_name,
                'our_direction': our_dir,
                'our_direction_cn': '买入(收券)' if our_dir == 'bid' else ('卖出(出券)' if our_dir == 'ofr' else None),
                'evidence_text': effective_line.strip(),
            })
            consumed_spans.append((line_start, eff_end))

    if not consumed_spans:
        return deals, s

    chars = list(s)
    for a, b in consumed_spans:
        for i in range(a, min(b, len(chars))):
            chars[i] = ' '
    remainder = re.sub(r'------------单券汇总------------', ' ', ''.join(chars))
    return deals, remainder.strip()


def _parse_tabular_quotes(s: str) -> list[dict] | None:
    """解析带表头的做市/推荐报价表（如批量语料 #26、#29）。"""
    lines = [ln.strip() for ln in s.splitlines() if ln.strip()]
    if len(lines) < 2:
        return None

    # 表头格式1：年限说明 债券代码 债券名称 量 ofr
    header_idx = None
    mode = None
    for idx, ln in enumerate(lines[:4]):
        if '债券代码' in ln and '债券名称' in ln and ('ofr' in ln.lower() or 'bid' in ln.lower()):
            header_idx = idx
            mode = 'sh_mm'
            break
        if '代码' in ln and '简称' in ln and 'bid' in ln.lower() and 'ofr' in ln.lower():
            header_idx = idx
            mode = 'cnbd_table'
            break
    if header_idx is None:
        return None

    quotes = []
    for ln in lines[header_idx + 1:]:
        code_m = re.search(r'(\d{6,9}\.(?:SH|SZ|IB|BJ)|\d{6,9})', ln, re.I)
        if not code_m:
            continue
        code, mkt = split_code_market(code_m.group(1))
        before = ln[:code_m.start()].strip()
        after = ln[code_m.end():].strip()
        if mode == 'sh_mm':
            tenor_raw = before or None
            tail_m = re.search(r'(\d+(?:,\d{3})*(?:\.\d+)?)\s+(\d+\.\d+)\s*$', after)
            if not tail_m:
                continue
            bname = after[:tail_m.start()].strip()
            vol_wan, _ = parse_volume_expr(tail_m.group(1))
            ofr_y = float(tail_m.group(2))
            quotes.append({
                'bond_code': code,
                'market': mkt,
                'bond_name': re.sub(r'\s+', '', bname),
                'tenor_raw': tenor_raw,
                'exercise_flag': None,
                'quote_side': 'ofr',
                'side_source': 'structure',  # 表头列名给出 ofr
                'bid_yield_pct': None,
                'ofr_yield_pct': ofr_y,
                'bid_volume_wan': None,
                'ofr_volume_wan': vol_wan,
                'bid_volume_parts_wan': [],
                'ofr_volume_parts_wan': [vol_wan] if vol_wan else [],
                'yield_pct': ofr_y,
                'volume_wan': vol_wan,
                'net_price': None,
                'valuation_cnbd': None,
                'valuation_csi': None,
                'coupon_pct': None,
                'rating_raw': None,
                'settlement_raw': None,
                'broker_raw': None,
                'price_notation': 'ABSOLUTE',
                'raw_price_token': tail_m.group(2),
                'anchor_yield_pct': None,
                'tags': ['做市券'],
                'evidence_text': ln,
            })
        elif mode == 'cnbd_table':
            tokens = after.split()
            if len(tokens) < 6:
                continue
            bname = tokens[0]
            rating = tokens[1] if RATING_TOKEN_RE.fullmatch(tokens[1]) else None
            nums = [float(t) for t in tokens[2 if rating else 1:] if re.fullmatch(r'\d+(?:\.\d+)?', t)]
            if len(nums) >= 4:
                cnbd, bid_y, ofr_y, vol_w = nums[0], nums[1], nums[2], nums[3]
                tenor_toks = before.split()
                tenor_raw = (tenor_toks[-1] + 'Y') if tenor_toks else None
                quotes.append({
                    'bond_code': code,
                    'market': mkt,
                    'bond_name': bname,
                    'tenor_raw': tenor_raw,
                    'exercise_flag': None,
                    'quote_side': 'bilateral',
                    'side_source': 'structure',  # 表头列名给出 bid/ofr
                    'bid_yield_pct': bid_y,
                    'ofr_yield_pct': ofr_y,
                    'bid_volume_wan': vol_w,
                    'ofr_volume_wan': vol_w,
                    'bid_volume_parts_wan': [vol_w],
                    'ofr_volume_parts_wan': [vol_w],
                    'yield_pct': ofr_y,
                    'volume_wan': vol_w,
                    'net_price': None,
                    'valuation_cnbd': cnbd,
                    'valuation_csi': None,
                    'coupon_pct': None,
                    'rating_raw': rating,
                    'settlement_raw': None,
                    'broker_raw': None,
                    'price_notation': 'ABSOLUTE',
                    'raw_price_token': f'{bid_y}/{ofr_y}',
                    'anchor_yield_pct': cnbd,
                    'tags': [],
                    'evidence_text': ln,
                })
    return quotes or None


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
        r'(?<![0-9])\d{4}[-/.]\d{1,2}[-/.]\d{1,2}(?![0-9])',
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
        meta['settlement_raw'] = re.sub(r'\s+', '', settle_m.group(0)).upper()
    work = SETTLEMENT_DATE_TOKEN_RE.sub(blank, work)

    # 严格行权判定：仅当有效报价/有效报量数字本身含『行权』字样（排除空缺位 "--(* 行权)" 及估值说明）时才标为行权
    work_for_ex = re.sub(r'--\s*\(\s*\*?\s*[,，]?\s*(?:行权|到期)\s*\)', ' ', work)
    _vol_u = r'(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)?'
    if re.search(rf'\d+(?:\.\d+)?\s*{_vol_u}\s*\*?%?\s*(?:\(\s*\*?\s*[,，]?\s*)?行权', work_for_ex, re.I):
        meta['exercise_flag'] = '行权'
    elif re.search(rf'\d+(?:\.\d+)?\s*{_vol_u}\s*\*?%?\s*(?:\(\s*\*?\s*[,，]?\s*)?到期(?:\s|$|[)）,，*])', work_for_ex, re.I):
        meta['exercise_flag'] = '到期'

    # 评级
    rm = RATING_TOKEN_RE.search(work)
    if rm:
        meta['rating_raw'] = rm.group(0).replace(' ', '')
        work = RATING_TOKEN_RE.sub(blank, work)

    return work, meta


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

    # 提取期限、券码、券名
    tenor_m = TENOR_TOKEN_RE.search(core_seg)
    tenor_raw = tenor_m.group(0).strip() if tenor_m else None

    code_m = BOND_CODE_FULL_RE.search(core_seg)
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
    name_candidates = [
        nc for nc in BOND_NAME_QUOTE_RE.findall(work)
        if not re.fullmatch(r'[0-9a-f]{6,}', nc, re.I)
    ]
    name_candidates = [
        n for n in name_candidates
        if not re.fullmatch(r'\d+(?:Y|D|M|亿|万|BP)', n, re.I)
        and not any(k in n for k in ('中债', '中证', '票面', '发行', '到期', '余额', '明天', '今天'))
    ]
    bond_name = name_candidates[0] if name_candidates else None
    if bond_name:
        work = work.replace(bond_name, ' ', 1)

    if not bond_code and not bond_name:
        return None, '\n'.join(trailing_utterances)

    # R5: 段内呼喊（如 S16 "私募 ofr 亳建~"）在段内吸收，不下放口语层
    work = re.sub(r'(?<![A-Za-z])(?:ofr|offer|bid)\s+[\u4e00-\u9fff]{2,6}\s*[*~～!！]+\s*$', ' ', work, flags=re.I)

    # R5: 检查单句内嵌尾部动作（如 S14 "... 【国利】 Ofr好到1.75行权，你Bid1.82行权" 或 S09 "这个看么"），剥离并下放给口语层
    inline_tail_m = re.search(
        r'((?:(?:Ofr|Bid)\s*(?:好到|退到|改到|给到|在)|你\s*(?:Bid|Ofr)|市场成交|这俩一家的|这个看[么吗?？]|这个还继续看)[^\n]*)$',
        core_seg,
        re.I,
    )
    if inline_tail_m:
        tail_txt = inline_tail_m.group(1).strip()
        work = work.replace(inline_tail_m.group(1), ' ')
        if tail_txt:
            trailing_utterances.append(tail_txt)

    bid_y, ofr_y = None, None
    bid_vol, ofr_vol = None, None
    bid_parts, ofr_parts = [], []
    quote_side = inherited_side
    # 方向来源：explicit=片段里有方向词（出/卖/要/收/买/ofr/bid）；structure=斜杠双边盘口；
    # inherited=批量表头继承；default=单边且无任何方向词，沿用历史口径按 ofr 记（下游可据此区分）
    side_source = 'inherited' if inherited_side else None

    # 先剥离紧贴价格的 (*,行权) / (* 行权) / (*,今天+0) 等括号修饰以简化双边斜杠识别
    clean_work = re.sub(r'\(\s*\*?[^()]{0,16}\)', '*', work)

    # 模式A/B：存在双边斜杠 '/'
    # 区分「价格对 2.26/2.2575* + 数量对 --/1000」与「交错式 1.87* -- / 1.85* 3000」或「2.26* 2k / 2.25* 50kw」
    unit_pat = r'(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)'
    single_v_tok = rf'(?:\d+(?:\.\d+)?\s*{unit_pat}|\d+)'
    price_tok = r'(?:--|-|Bid\*?|Ofr\*?|\d+\.\d+\*{0,2}%?|\d+\*(?!\d))'
    vol_tok = rf'(?:--(?:\*\+--\*)*\*?|{single_v_tok}(?:\*\+{single_v_tok}|\+{single_v_tok}|\*\+--|\+--)*\*?)(?![A-Za-z0-9])'

    interleaved_m = re.search(
        rf'(?<![0-9./*])({price_tok})\s+({vol_tok})\s*/\s*({price_tok})(?:\s+({vol_tok}))?(?!\s*/)',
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
        # 确认 v1 不是无单位带小数点的收益率
        if '.' not in (v1 or '') or bool(re.search(unit_pat, v1 or '', re.I)):
            bid_y = parse_p(p1)
            ofr_y = parse_p(p2)
            bid_vol, bid_parts = parse_volume_expr(v1) if v1 else (None, [])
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

    # 模式C：单边行情（如 "1.72*出2200"、"--1.80请示"、"1.82 offer 1k"、"AAA 2000 1.44*"、"2.01行权 可以出2k"）
    if bid_y is None and ofr_y is None:
        # 「还能要 1000」「要 2000」：对手要买，记 bid 侧（FR-06.1）；「要吗/要不要/需要」不算方向词
        side_m = re.search(
            r'(?:(?<![A-Za-z])(ofr|offer|bid)(?![A-Za-z])|(双边))|(?<![发退需不想])(出|卖|收|买|要)(?=\s*\d|请示|$)',
            clean_work,
            re.I,
        )
        detected_side = inherited_side
        if side_m:
            tok = (side_m.group(1) or side_m.group(2) or side_m.group(3)).lower()
            if tok in ('ofr', 'offer', '出', '卖'):
                detected_side = 'ofr'
                side_source = 'explicit'
            elif tok in ('bid', '收', '买', '要'):
                detected_side = 'bid'
                side_source = 'explicit'
            elif tok == '双边':
                detected_side = 'bilateral'
                side_source = 'explicit'

        # 提取收益率与数量
        # 先找明确形式 "--1.80请示" 或 "1.72*出2200"
        out_combo = re.search(
            rf'(\d+\.\d+|\d{{1,2}}(?=\s*(?:%|行权|到期)))\*?%?\s*(?:行权|到期)?\s*(?:成交价)?(?:出|给|卖)\s*(\d+(?:\.\d+)?\s*{unit_pat}?)(?![A-Za-z0-9])',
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
            # 先提取带单位数量如 1k, 4kw, 2000万, 5,000.00
            explicit_vols = []
            for vm in re.finditer(rf'(?<![0-9.])(\d{{1,3}}(?:,\d{{3}})+(?:\.\d+)?|\d+(?:\.\d+)?\s*{unit_pat})(?![A-Za-z0-9])', masked_for_y, re.I):
                vv, vp = parse_volume_expr(vm.group(1))
                if vv is not None and vv >= 100:
                    explicit_vols.append((vv, vp))
                    masked_for_y = masked_for_y[:vm.start()] + ' ' * (vm.end() - vm.start()) + masked_for_y[vm.end():]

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
            if detected_side is None:
                side_source = 'default'
            detected_side = detected_side or 'ofr'
            if detected_side == 'bid':
                bid_y, bid_vol, bid_parts = y_main, v_main, vp_main
            else:
                ofr_y, ofr_vol, ofr_parts = y_main, v_main, vp_main
            quote_side = detected_side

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
    return quote, '\n'.join(trailing_utterances)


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

    tabular = _parse_tabular_quotes(s_clean)
    if tabular:
        if segment_log is not None:
            for idx_q, tq in enumerate(tabular):
                segment_log.append({'line_no': idx_q + 1, 'text': tq.get('evidence_text') or '', 'span': None, 'status': 'PARSED', 'quote_index': idx_q})
        return tabular, '\n'.join(extra_utterances)

    # 检测全局方向前缀（如 "ofr:", "请示ofr*~", "今日二级OFR:", "OFR", "bid"）
    inherited_side = None
    head_m = re.match(r'^\s*(?:今日(?:二级)?\s*)?(?:请示\s*)?(ofr|offer|bid)\s*[*~:：]*\s*', s_clean, re.I)
    if head_m:
        inherited_side = 'ofr' if head_m.group(1).lower() in ('ofr', 'offer') else 'bid'

    # 多券切分锚点：
    # 1) 显式方向前缀 + 期限 / 券名（如 "Ofr 25厦港务MTN004...", "双边 26光大控股MTN002...", "暗盘 1.55Y+N...", "OFR 0.37Y..."）
    # 2) 期限 token 开头（如 "1.65Y + 2Y 032400991.IB...", "348D 112611015...", "行权2.29Y 25华建02..."）
    # 3) "2.17%行权 ofr 258388..." 价格前置多券列表
    # 4) 按行独立无期限简短 offer 行（如批量语料 #27 "26国安实业MTN001，2.36 offer\n4k 281972.SH..."）
    # 中介名/编号前缀不参与切分判断：在等长剥离后的文本上找锚点，再按同一下标切原文
    s_dec = strip_broker_decor(s_clean)
    if len(s_dec) != len(s_clean):
        s_dec = s_clean
    if inherited_side and '\n' in s_clean and not TENOR_TOKEN_RE.search(s_clean):
        row_segments = [ln.strip() for ln in s_clean.splitlines() if ln.strip()]
    elif re.search(r'\d+\.\d+%?(?:行权)?\s+ofr\s+\d{6,9}\s+', s_dec, re.I):
        starts = [m.start() for m in re.finditer(r'\d+\.\d+%?(?:行权)?\s+ofr\s+\d{6,9}\s+', s_dec, re.I)]
        row_segments = [s_clean[a:b].strip() for a, b in zip(starts, starts[1:] + [len(s_clean)])]
        inherited_side = 'ofr'
    elif re.match(r'^\s*请示ofr\*~', s_clean, re.I):
        body = re.sub(r'^\s*请示ofr\*~\s*', '', s_clean, flags=re.I)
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
            if prefix and not re.fullmatch(r'(?:今日(?:二级)?\s*)?(?:请示\s*)?(?:ofr|offer|bid|MTN|暗盘|双边)\s*[*~:：]*', prefix, re.I):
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
        local_head = re.match(r'^(双边|Ofr|OFR|Bid)\s+', seg)
        if local_head:
            tok = local_head.group(1).lower()
            seg_side = 'bilateral' if tok == '双边' else ('ofr' if tok == 'ofr' else 'bid')
        pos = s.find(seg, search_cursor)
        seg_span = (pos, pos + len(seg)) if pos >= 0 else None
        if pos >= 0:
            search_cursor = pos + len(seg)
        q, tail = _parse_single_quote_segment(seg, seg_side, assume_market=(seg_idx - 1) in split_siblings)
        if q is not None:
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
