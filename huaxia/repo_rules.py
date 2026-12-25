"""Conservative, standalone repo grammar for a Dify Code node.

Only lexical tokens and explicit clause relationships are interpreted. Unknown
syntax returns None for the caller's model fallback. Transport perspective and
the completed contract defaults belong to the guard, not this parser.
"""
# --- AMOUNT_EXPRESSION_BEGIN ---
import re
from decimal import Decimal, localcontext


_AMT_CN_AFTER = re.compile(
    r'(?:[ \t]+(?=\d|T\+)|[ \t]*(?:$|[\r\n,，。;；:：+＋、!?！？)）]|隔夜|\d+(?:[DM]|天|日|个月)|利率|收益率|'
    r'净价|全价|价格?|出|借|收|买入?|卖出?|成交|给[我你]|明天|今天|清算|到期|行权|起步|起量|起|以上|以下|以内|bid|ofr|offer|done|改为|改成|调整为))', re.I)
_AMT_HUNDRED = r'百万元?(?=' + _AMT_CN_AFTER.pattern + r')'
AMOUNT_NUMBER_PATTERN = r'(?:(?:\d{1,3}(?:[,，]\d{3})+|\d+)(?:[.．]\d+)?|[.．]\d+)'
AMOUNT_UNIT_PATTERN = rf'(?:kw|ed|k|w|e|千万元?|{_AMT_HUNDRED}|个亿|亿元|万元|亿|万|元)'
MONEY_UNIT_PATTERN = rf'(?:kw|k|w|e|千万元?|{_AMT_HUNDRED}|个亿|亿元|万元|亿|万|元)'
_AMT_FACTORS = {
    'e': Decimal(10000), 'ed': Decimal(10000), '亿': Decimal(10000), '亿元': Decimal(10000),
    'k': Decimal(1000), 'kw': Decimal(1000), '千万': Decimal(1000),
    '个亿': Decimal(10000), '千万元': Decimal(1000),
    '百万': Decimal(100), '百万元': Decimal(100),
    'w': Decimal(1), '万': Decimal(1), '万元': Decimal(1), '元': Decimal('0.0001'),
}
_AMT_ASCII = str.maketrans('０１２３４５６７８９ＥｅＤｄＫｋＷｗ，．＋－％　', '0123456789EeDdKkWw,.+-% ')
_AMT_PART = re.compile(r'(' + AMOUNT_NUMBER_PATTERN + r')(?:[ \t]*(' + AMOUNT_UNIT_PATTERN + r'))?', re.I)
_AMT_JOIN = re.compile(r'(?:[ \t]*\+)+[ \t]*')
# 候选区间吃完整个分组串，合法性留给 fullmatch。英文单位后可紧接明确的百分比报价。
_AMT_TOKEN = (r'(?:\d+(?:,+\d+)*(?:\.\d+)*|\.\d+)'
              rf'(?:[ \t]*(?:千万元?|{_AMT_HUNDRED}|个亿|亿元|万元|亿|万|元|(?:kw|ed|k|w|e)'
              r'(?:(?![A-Za-z0-9])|(?=\d+(?:\.\d+)?[ \t]*%))))?')
_AMT_CANDIDATE = re.compile(r'(?<![\d.])' + _AMT_TOKEN + r'(?:(?:[ \t]*\+)+[ \t]*' + _AMT_TOKEN + r')*', re.I)
_AMT_FIELD = re.compile(
    r'(?:金额|规模|本金|总额|总量|数量|(?<![整散少小大有无没余增减限放海巨足全常通起])量|合计|总计|总共|面额|面值|分户|多户|加总)'
    r'(?:[（(]\s*(' + AMOUNT_UNIT_PATTERN + r')\s*[)）])?\s*'
    r'(?:(?:更正|改|调整|增|减|加|追加|变)(?:为|成|到|至)?|为|是|从|[:：=])?\s*$', re.I)
_AMT_OTHER_FIELD = re.compile(
    r'(?:价格|报价|(?<!询)价|收益率|利率|折算率?|折扣率?|打折|质押率|票息|票面|押券面额|券面|面额|面值|'
    r'天数|期限|清算日?|结算日?|交收日?|起息日?|到期日|日期|时间|尾号|账号|帐号|编号|约定号|代码|券码|'
    r'手机号?|电话|产品号|产品代码|户号)\s*(?:(?:更正|改|调整|变)(?:为|成|到|至)?|为|是|[:：=])?\s*$')
_AMT_NON_AMOUNT_SUFFIX = re.compile(r'[ \t]*(?:%|bp|[dmy]|天|日|周|月|年|个[月户]|时|分|号|笔|期|类|折|档)', re.I)
_AMT_NEXT_FIELD = re.compile(
    r'[ \t]*\+[ \t]*(?:国债|信用|押|质押|利率|银行|交易|资金|单笔|国股|宽松|整量|借|出|非银|存单|AA|上清|早还|隔夜|清算|结算|期限)', re.I)
_AMT_RATE_SEPARATOR = re.compile(
    r'((?:利率|收益率|价格|报价|(?<!询)价)\s*(?:更正为|改[为成到]?|调整为|为|[:：=])?\s*\d{1,3}),'
    r'(?=' + AMOUNT_NUMBER_PATTERN + r'[ \t]*' + AMOUNT_UNIT_PATTERN + r')', re.I)


# 仅接收完整的大额单位。数量和单位等长转写，证据、名称与操作对象仍取原文。
AMOUNT_CN_PATTERN = r'[一二两三四五六七八九](?:千[一二两三四五六七八九]百万元?|[百千]万元?|个亿|亿元?)'
_AMT_CN = re.compile(AMOUNT_CN_PATTERN)
_AMT_CN_DIGIT = str.maketrans('一二三四五六七八九两', '1234567892')
_AMT_CN_BEFORE = re.compile(
    r'(?:^|[\r\n,，。;；:：+＋、=%％(（]|\d[ \t]+|(?:金额|数量|量|面额|面值|规模|本金|合计|总共|总额|分户)(?:从|由|是|为)?|'
    r'单笔|起量|起点|最低|至少|最少|'
    r'出|借|收|买入?|卖出?|融入|要|拿|给[我你]?|来|成交|隔夜|\d+(?:[DM]|天|日|个月)|bid|ofr|offer|done|'
    r'改[量为成到至]?|调整[为成到至]?|增加?|减少?|追加|更正[为成到至]?)[ \t]*$', re.I)
_AMT_CN_PROTECTED = re.compile(
    r'(?:账户名?|户名|产品(?:名称?)?|券名|简称|债券名称|机构|买方|卖方|买入方|卖出方|对手方?|代码|账号|约定号|'
    r'日期|清算|交割|价格?|利率|收益率|利差|期限|折扣|票面|票息|(?:市场|昨日|今日|全天|累计|最新|前笔|上笔|统计)\s*成交量?)'
    r'\s*(?:[:：=]|改[为成到]?|调整为)?\s*$|\d(?:[ \t]*[+＋])+[ \t]*$')


def chinese_amount_view(text):
    """只在独立数量位转写，不把券名、户名或不明单位改成数字。"""
    if '万' not in text and '亿' not in text:
        return text

    def replace(match):
        before = text[max(0, match.start() - 32):match.start()]
        if (not _AMT_CN_BEFORE.search(before) or _AMT_CN_PROTECTED.search(before)
                or not _AMT_CN_AFTER.match(text, match.end())):
            return match[0]
        value = match[0].translate(_AMT_CN_DIGIT)
        if value[1] == '千' and value[2].isdigit():
            # X千Y百万 → XY00万，单位和原始字符数均不变。
            return value[0] + value[2] + '00' + value[4:]
        return value

    return _AMT_CN.sub(replace, text)


def amount_token_view(text):
    """逐字符转换，保留起止位置。明示整数利率后的分隔符不能并入紧随的千分位数量。"""
    raw = chinese_amount_view(str(text or '').translate(_AMT_ASCII))
    return _AMT_RATE_SEPARATOR.sub(r'\1、', raw)


def parse_amount_expression(expr, *, domain='money', default_unit='', allow_zero=False, explicit_default=False):
    """输入完整数量位，输出万元合计和按原顺序排列的分项，任何一项不明则整体拒绝。"""
    text = chinese_amount_view(str(expr if expr is not None else '').translate(_AMT_ASCII).strip())
    if not text or '\n' in text or '\r' in text:
        return None, []
    parsed = []
    for part in _AMT_JOIN.split(text):
        match = _AMT_PART.fullmatch(part)
        if not match:
            return None, []
        number, unit = match[1], (match[2] or '').lower()
        if (len(number) > 48 or len(number.replace(',', '').replace('.', '').strip('0')) > 17
                or (domain != 'spot' and unit == 'ed')):
            return None, []
        parsed.append((number, Decimal(number.replace(',', '')), unit))
    grouped = len(parsed) > 1
    default_unit = default_unit.lower()
    trailing = parsed[-1][2]
    yi_anchor = any(u in ('e', 'ed', '亿', '个亿', '亿元') for _, _, u in parsed)
    # 只有尾项标亿，前面同时存在大、小裸整数，无法判断小整数与哪项共用单位。
    if (yi_anchor and not default_unit and all(not u for _, _, u in parsed[:-1])
            and any(n.isdigit() and d >= 100 for n, d, _ in parsed[:-1])
            and any(n.isdigit() and d < 100 for n, d, _ in parsed[:-1])):
        return None, []
    short_spot = (domain == 'spot' and grouped and not default_unit
                  and all(not u and n.isdigit() and d < 50 for n, d, u in parsed))
    parts = []
    for number, value, unit in parsed:
        has_explicit_unit = bool(unit) or (bool(default_unit) and bool(explicit_default))
        if not unit:
            if default_unit:
                if not explicit_default and '.' in number and Decimal('0') < value < Decimal('1') and default_unit in ('w', '万', '万元'):
                    unit = '亿'
                else:
                    unit = default_unit
            elif short_spot:
                unit = 'k'
            elif ',' in number or (grouped and value >= 100):
                unit = 'w'
            elif grouped and trailing:
                unit = trailing
            elif grouped and yi_anchor and '.' in number:
                unit = '亿'
            elif '.' in number and Decimal('0') < value < Decimal('1') and not grouped:
                # 裸小数 0.1 / 0.2 / 0.5 无单位时按 0.1e（亿元）换算，而非 0.1 元或 0.1 万
                unit = '亿'
            elif value == 0 and not grouped and allow_zero:
                unit = 'w'
            elif ((number.isdigit() or number.endswith('.00')) and value >= 50
                  or (number.isdigit() and domain == 'money' and not grouped)):
                unit = 'w'
            else:
                return None, []
        if unit not in _AMT_FACTORS:
            return None, []
        wan = value * _AMT_FACTORS[unit]
        if has_explicit_unit:
            if wan <= 0 and not (allow_zero and not grouped and wan == 0):
                return None, []
        elif wan < 1 and not (allow_zero and not grouped and wan == 0):
            return None, []
        if Decimal(str(float(wan))) != wan:
            return None, []
        parts.append(wan)
    with localcontext() as ctx:
        ctx.prec = 64
        total = sum(parts)
    if Decimal(str(float(total))) != total:
        return None, []
    return float(total), [float(v) for v in parts]


def _amt_implied_sum_unit(line, expr, parts, field):
    if field or re.search(r'分户|多户|合计|总计|加总|金额|本金|总额', line):
        return '亿' if '.' in expr else 'w'
    if (re.search(r'出|借|融入|融出|收|隔夜|O/N|\d+\s*(?:[dDmM天日]|个月)', line)
            and all(re.fullmatch(r'\d+(?:,\d{3})*', part) and Decimal(part.replace(',', '')) >= 50 for part in parts)):
        return 'w'
    # 无单位的独立分户模板须另有方向、期限和报价。单纯两项组合价不据此加总。
    if (len(parts) >= 3 and re.search(r'出|借|融入|融出|收', line)
            and re.search(r'隔夜|O/N|\d+\s*(?:[dDmM天日]|个月)', line)
            and re.search(r'\d+\.\d+|\d+\s*%', line.replace(expr, '', 1))):
        return '亿' if '.' in expr else 'w'
    return ''


def amount_expression_spans(text, *, domain='money'):
    """返回原文坐标下的 (有效金额串, 非法或不明确区间)，不合并独立字段或跨行数字。"""
    raw = amount_token_view(text)
    valid, rejected = [], []
    for match in _AMT_CANDIDATE.finditer(raw):
        start, end = match.span()
        expr = match[0]
        before, after = raw[max(0, start - 40):start], raw[end:end + 30]
        field = _AMT_FIELD.search(before)
        if domain == 'money' and (_AMT_OTHER_FIELD.search(before) or re.search(r'\d(?:kw|[kwe])$', before, re.I)):
            continue
        if _AMT_NON_AMOUNT_SUFFIX.match(after) and not re.search(r'[a-zA-Z亿万元]$', expr):
            # 价格条件的“单笔低于2亿+3bp”中，加点有独立单位，不能吞掉前面的金额门槛。
            prefix = expr.rpartition('+')[0].rstrip()
            if not (re.match(r'[ \t]*(?:bp|%)', after, re.I) and re.search(r'[a-zA-Z亿万元]', prefix)):
                continue
            expr = prefix
            end = start + len(expr)
        parts = _AMT_JOIN.split(expr)
        explicit = bool(re.search(r'[a-zA-Z亿万元]', expr))
        grouped = len(parts) > 1
        default = (field[1] or '') if field else ''
        if grouped and not explicit and not default and domain == 'money':
            line_end = raw.find('\n', end)
            line = raw[raw.rfind('\n', 0, start) + 1:line_end if line_end >= 0 else len(raw)]
            default = _amt_implied_sum_unit(line, expr, parts, field)
            if not default or re.search(r'[+-]\s*$', before) or re.match(r'\s*[+-]', after):
                rejected.append((start, end))
                continue
        if field and not (explicit or grouped) and field[0].strip() == '量' and not field[1]:
            # 无单位、无冒号/改量词的孤立“量 1.53”可能是利率而非非法金额，不写入 rejected 毒化 _rates。
            if '.' in expr and ',' not in expr and not expr.endswith('.00'):
                try:
                    if 1.0 <= float(expr) <= 25.0:
                        continue
                except ValueError:
                    pass
        if not (explicit or grouped or field):
            line_start = raw.rfind('\n', 0, start) + 1
            line_end = raw.find('\n', end)
            line = raw[line_start:line_end if line_end >= 0 else len(raw)]
            rest = line[:start - line_start] + ' ' + line[end - line_start:]
            bare_sub_one = (
                bool(re.fullmatch(r'0\.\d{1,4}', expr))
                and 0 < float(expr) < 1
                and not re.search(r'[+\-]\s*$', before)
                and not _AMT_OTHER_FIELD.search(before)
            )
            if bare_sub_one:
                val_f = float(expr)
                if domain == 'money':
                    has_funding_ctx = bool(re.search(r'借|出|融入|融出|收|隔夜|O/N|[1-9]\d*\s*(?:[DdMm天日]|个月)', line, re.I))
                    has_other_explicit_amt = bool(re.search(rf'{AMOUNT_NUMBER_PATTERN}\s*{AMOUNT_UNIT_PATTERN}', rest, re.I))
                    has_other_rate = bool(re.search(r'(?<![\d.])(?:[1-9]\d*\.\d+|\d+\s*%)', rest))
                    if not (has_funding_ctx and not has_other_explicit_amt and (val_f < 0.3 or has_other_rate)):
                        continue
                else:
                    # 现券无单位 0.1 等价 0.1e=1000万；>=0.3 的小数（如 0.85 bid 2000）仅当同行已有独立价格且紧跟交易动作词才视作量
                    has_other_price = bool(re.search(r'(?<![\d.])\d{1,2}\.\d+', rest))
                    after_trade_verb = bool(re.search(r'(?:bid|ofr|offer|成交|拿|要|给|收|出|买|卖|来)\s*$', before, re.I))
                    if not (val_f < 0.3 or (has_other_price and after_trade_verb)):
                        continue
            else:
                # 千分组和整万元的 .00 写法在资金量价列占金额位。普通小数和日期不能借此成为本金。
                if (domain != 'money' or not (',' in expr or re.fullmatch(r'[1-9]\d{2,}\.00', expr))
                        or not re.search(r'借|出|融入|融出|隔夜|O/N|[1-9]\d*\s*(?:[DdMm天日]|个月)',
                                         before.rsplit('\n', 1)[-1] + ' ' + after.split('\n', 1)[0])):
                    continue
        if ((re.match(r'[ \t]*\+', after) and not _AMT_NEXT_FIELD.match(after))
                or re.match(r'[kwe亿万元]', after, re.I)
                or re.search(r'\+[ \t]*-[ \t]*$', before)):
            rejected.append((start, end))
            continue
        total, values = parse_amount_expression(
            expr,
            domain=domain,
            default_unit=default,
            explicit_default=bool(field and field[1]),
        )
        if total is None:
            rejected.append((start, end))
        else:
            valid.append((start, end, total, values))
    return valid, rejected
# --- AMOUNT_EXPRESSION_END ---


_N = r'(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?'
_U = MONEY_UNIT_PATTERN
_A = _N + r'\s*' + _U
_T = r'(?:隔夜|O/N|[1-9]\d*\s*(?:个月|[dDmM天日月]))'
_TENOR = re.compile(
    r'(?:隔夜|[1-9]\d*\s*(?:[dDmM天日月])?)\s*[-到至]\s*' + _T
    + r'|' + _T + r'(?:\s*(?:或|/)\s*' + _T + r')*', re.I)
_AMOUNT = re.compile(_A, re.I)
_NUMBER = re.compile(_N + r'\s*%?')
_NEGATED_DIR_PHRASE_RE = re.compile(
    r'(?:不(?:能|再|要|会|愿|想|做|用|可|敢|打算|准备)|没(?:法|办法|有办法|能力)|无法|别|无需|拒绝|禁止|暂不|先不|停止|取消)\s*'
    r'(?:正回购|逆回购|出借|借出|融入|融出|借|出|收)|'
    r'(?:出借|借出|融入|融出|借|出)\s*不(?:到|了|出去|去|成|下来|出来|动|行|着)|'
    r'(?:借不出|融不出|收不到|收不了)'
)
_DIRECTION = re.compile(
    r'(?<!不)(?<!没)(?<!未)(?<!非)(?:正回购|逆回购)|'
    r'(?<!不)(?<!没)(?<!未)(?:出借|借出|融入|融出|(?<!出)借(?!出|期))|'
    r'(?<!发)(?<!不)(?<!没)(?<!未)(?<!借)(?<!融)出(?=$|[\s，,；;:：\d]|给|资金|隔夜|宽松|整量|信用|存单|利率|上清|中债|在账|国股|地方|二级|社保|货币|早还)|'
    r'(?:^|(?<=\s))收(?=$|\s|资金|隔夜|整量|国股|信用|\d)')
_OWN_SUBJECT_FALLBACK_RE = re.compile(
    r'(?<!给)(?<!对)(?<!向)(?<!@)'
    r'(华夏理财(?:有限责任公司)?|华理|华夏(?:合盈|固收|龙盈|悦享|稳健|现金|添益|惠盈|增盈|纯债)[^\s，,；;：:]{0,16}?)'
    r'\s*(?:借出|出借|融入|融出|正回购|逆回购|(?<!出)借(?!出|期)|(?<!借)出|(?<![固增应净丰创])收(?!\d+号))')
_SUBJECT_CAND_RE = re.compile(r'([^\s，,；;：:]{2,32}?)\s*(?:借出|出借|融入|融出|正回购|逆回购|(?<!出)借(?!出|期)|(?<!借)出|(?<![固增应净丰创])收(?!\d+号))')
_FIELDS = {
    '本方户': 'our_account_raw', '本方账户': 'our_account_raw',
    '对手方户': 'counterparty_account_raw', '对手方账户': 'counterparty_account_raw',
    '对手账户': 'counterparty_account_raw', '对手机构': 'counterparty_institution_raw',
    '本方交易员': 'our_trader_raw', '对手交易员': 'counterparty_trader_raw',
}
_COLLATERAL = (
    (r'二永|次永|二级(?:资本债)?|次级', '二级资本债'),
    (r'二永|次永|永续(?:债)?', '永续债'),
    (r'信用(?:债)?', '信用债'), (r'存单|CD', '存单'),
    (r'利率(?:债)?(?!\s*[:：(%（])', '利率债'),
    (r'地方(?:债)?', '地方债'), (r'商金|商业银行金融债', '商业银行金融债'),
    (r'PPN', 'PPN'),
)
_TAG = re.compile(r'单笔整量|大整量|整量起|整量|不接受散量|散量|少量|小量|大量|有量|余量|在账款|在账|在库|宽松|可早到账|一笔出|一笔|早还|上午还款|整')
_RATE = re.compile(r'(?<![\d.])(?:\d+\.\d+\s*%?|\d+\s*%)')


def _blank(text, start, end):
    return text[:start] + ' ' * (end - start) + text[end:]


def _wan(number, unit='w'):
    value, _ = parse_amount_expression(number, default_unit=unit)
    if value is None:
        raise ValueError('amount below minimum 1 wan')
    return value


def _repo_amount_lists(raw):
    amounts, invalid = amount_expression_spans(raw)
    if invalid:
        raise ValueError('invalid or ambiguous amount')
    return [span for span in amounts if len(span[3]) > 1]


def _amount(raw):
    match = re.fullmatch(r'(' + _N + r')\s*(' + _U + r')?', raw.strip(), re.I)
    if not match:
        raise ValueError('amount syntax')
    if match[2]:
        value, _ = parse_amount_expression(f'{match[1]}{match[2]}')
        if value is None:
            raise ValueError('amount must be positive')
        return value
    return _wan(match[1], 'w')


def _tenor(raw):
    raw = re.sub(r'\s+', '', raw).upper()
    if raw in ('隔夜', 'O/N'):
        return '1D'
    m = re.fullmatch(r'(\d+)(D|M|天|日|个月|月)', raw)
    if not m:
        raise ValueError('tenor syntax')
    return m[1] + ('M' if m[2] in ('M', '月', '个月') else 'D')


def _tenor_fields(raw):
    parts = re.split(r'\s*[-到至]\s*', raw)
    if len(parts) == 2:
        left, right = parts
        if left.isdigit():
            left += re.search(r'(个月|[dDmM天日月])$', right)[1]
        lo, hi = _tenor(left), _tenor(right)
        if lo[-1] != hi[-1] or int(lo[:-1]) > int(hi[:-1]):
            raise ValueError('ambiguous tenor range')
        return {'tenor_min': lo, 'tenor_max': hi}
    parts = re.split(r'\s*(?:或|/(?=\s*\d))\s*', raw)
    if len(parts) > 1:
        return {'tenor_options': [_tenor(p) for p in parts]}
    return {'tenor': _tenor(raw)}


def _direction(text):
    text = _NEGATED_DIR_PHRASE_RE.sub(lambda m: ' ' * len(m.group(0)), text)
    text = re.sub(r'(?:有老板|谁|求)出出?(?:吗)?', '', text)
    matches = list(_DIRECTION.finditer(text))
    values = {'借' if m[0].strip() in ('借', '融入', '收', '正回购') else '出' for m in matches}
    if len(values) > 1:
        raise ValueError('mixed directions in one clause')
    return next(iter(values)) if values else None


def _metadata(text):
    """Extract exact raw qualifiers, shielding exclusions from positive types."""
    out = {}
    work = text
    # Repayment wording is an original-text tag only; no time calculation.
    specials = (
        r'(?:\d+|一)\s*(?:年|y)内(?:AAA)?(?:非二永)?',
        r'非私募户可银行二永', r'AA\+不看',
        r'押CD或一年内信用', r'更整量可谈', r'宽松对券',
        r'压券松', r'只能押利率', r'看bid',
        r'不押(?:永续债|二级资本债|信用债|存单|PPN)', r'非(?:PPN|永续|二永)',
    )
    other = []
    # Long restrictions win over a shorter contained phrase.
    hits = sorted((m for p in specials for m in re.finditer(p, text, re.I)),
                  key=lambda m: (m.start(), -len(m[0])))
    end = -1
    for m in hits:
        if m.start() < end:
            continue
        end = m.end()
        other.append(m[0])
        # A maturity restriction can still explicitly contain a rating/type.
        if re.search(r'AAA', m[0], re.I):
            out['rating_requirement_raw'] = re.search(r'AAA', m[0], re.I)[0]
        if m[0].startswith('押CD'):
            out['collateral_types'] = ['存单', '信用债']
        if m[0] == '只能押利率':
            out['collateral_types'] = ['利率债']
        work = _blank(work, m.start(), m.end())
    if len(other) > 1:
        # Raw fields must be a contiguous source substring, never joined text.
        raise ValueError('multiple independent other restrictions')
    if other:
        out['other_requirements_raw'] = other[0]

    patterns = (
        ('account_requirements_raw', r'限(?:公募基金公募户(?:\s+中信中金自营)?|公募大自营|公募/国债一级承销团|公募|券商自营)|可专户|专户'),
        ('counterparty_requirements_raw', r'(?<=给)(?:非银|银行)|非(?:[\u4e00-\u9fff]{2,})'),
        ('custody_market', r'(?:上清|中债)(?:或(?:上清|中债))?'),
        ('rating_requirement_raw', r'A{1,3}[+-]?(?:[/\\]A{1,3}[+-]?)*'),
        ('issuer_requirements_raw', r'国企|国股|大行|农行|铁道'),
    )
    # A party directly preceding its lending clause is not an issuer filter.
    party = re.search(r'(社保|货币)(?=\s*(?:出|隔夜|\d))|([\u4e00-\u9fff]+户)(?=出[）)])|([\u4e00-\u9fff]+宝)(?=出)|大行(?=\s*(?:隔夜)?\s*定价)', work)
    if party:
        out['quote_party_raw'] = party[0]
        work = _blank(work, party.start(), party.end())
    for field, pattern in patterns:
        matches = list(re.finditer(pattern, work, re.I))
        if len(matches) > 1:
            raise ValueError('multiple qualifiers: ' + field)
        if matches:
            m = matches[0]
            out[field] = m[0]
            work = _blank(work, m.start(), m.end())
    types = list(out.get('collateral_types', []))
    type_work = work
    for pattern, name in _COLLATERAL:
        matches = list(re.finditer(pattern, type_work, re.I))
        if matches and name not in types:
            types.append(name)
        for m in matches:
            work = _blank(work, m.start(), m.end())
    if types:
        out['collateral_types'] = types
    tags = []
    for m in _TAG.finditer(work):
        if m[0] not in tags:
            tags.append(m[0])
        work = _blank(work, m.start(), m.end())
    if tags:
        out['tags'] = tags
    return out, work


def _conditions(work):
    conditions = []
    pattern = re.compile(r'单笔\s*(?:(低于|小于)\s*(' + _A + r')|(' + _A
                         + r')\s*(以上|起))\s*(?:([+-]\s*' + _N + r')\s*bp|(' + _N + r')\s*%)', re.I)
    for m in list(pattern.finditer(work)):
        threshold = _amount(m[2] or m[3])
        condition = {('amount_lt_wan' if m[1] else 'amount_gte_wan'): threshold}
        if m[5]:
            condition['add_bp'] = float(m[5].replace(' ', '').replace(',', ''))
        else:
            condition['rate_pct'] = float(m[6].replace(',', ''))
        conditions.append(condition)
        work = _blank(work, m.start(), m.end())
    return conditions, work


def _atom(text, evidence, inherited_direction=None, direction_evidence=None, force_kind=None, *, subject_for=None):
    item = {'kind': force_kind or 'REPO_QUOTE', 'evidence_text': evidence,
            'direction_subject': 'sender', 'funding_direction': None}
    work = text
    for label, field in _FIELDS.items():
        m = re.search(re.escape(label) + r'\s*[:：]\s*([^;；\n]+)', work)
        if m:
            item[field] = m[1].strip()
            work = _blank(work, m.start(), m.end())
    work = chinese_amount_view(work)
    direction = _direction(work) or inherited_direction
    item['funding_direction'] = direction
    if direction:
        item['direction_evidence'] = direction_evidence or evidence
    own_evidence_fn = globals().get('has_explicit_own_institution_evidence')
    subject_match = None
    if subject_for is not None or callable(own_evidence_fn):
        for cand in _SUBJECT_CAND_RE.finditer(work):
            subject = subject_for(cand[1]) if subject_for is not None else (
                'huaxia' if own_evidence_fn(cand[1]) else None)
            if subject:
                subject_match = cand
                item['direction_subject'] = subject
                break
    else:
        subject_match = _OWN_SUBJECT_FALLBACK_RE.search(work)
        if subject_match:
            item['direction_subject'] = 'huaxia'
    if subject_match:
        work = _blank(work, subject_match.start(), subject_match.end())
    cp_match = re.search(r'(?:对手(?:方)?(?:机构)?|对方(?:机构)?)\s*(?:出借|借出|融入|融出|正回购|逆回购|(?<!出)借(?!出|期)|(?<!借)出|收)', work)
    if cp_match:
        item['direction_subject'] = 'counterparty'
        work = _blank(work, cp_match.start(), cp_match.end())
    conditions, work = _conditions(work)
    if conditions:
        item['pricing_conditions'] = conditions
    for a, b, total, parts in _repo_amount_lists(work):
        if 'amount_wan' in item:
            raise ValueError('multiple amount lists')
        item.update(amount_wan=total, amount_parts_wan=parts)
        label = re.search(r'(?:金额|合计|总计|分户|多户)(?:[（(](?:万元|亿元|万|亿|元)[)）])?\s*[:：]?\s*$', work[:a])
        work = _blank(work, label.start() if label else a, b)
    before_tenor = work
    tenors = list(_TENOR.finditer(work))
    if len(tenors) > 1:
        raise ValueError('multiple tenors in atom')
    if tenors:
        item.update(_tenor_fields(tenors[0][0]))
        work = _blank(work, tenors[0].start(), tenors[0].end())
    # Explicit amount and rate column labels take precedence over decimal syntax.
    for pattern, field in ((r'金额(?:[（(](万元|亿元|万|亿|元)[)）])?\s*[:：]?\s*(' + _N + r')\s*(' + _U + r')?', 'amount_wan'),
                           (r'利率(?:[（(]%[)）])?\s*[:：]?\s*(' + _N + r')\s*%?', 'rate_pct')):
        m = re.search(pattern, before_tenor, re.I)
        if m:
            if field == 'amount_wan':
                u_expl = m[3] or m[1]
                item[field] = _amount(f'{m[2]}{u_expl}') if u_expl else _wan(m[2], 'w')
            else:
                item[field] = float(m[1])
            work = _blank(work, m.start(), m.end())
    meta, work = _metadata(work)
    item.update(meta)

    range_pattern = re.compile(r'(' + _N + r')\s*(' + _U + r')?\s*(?:到|至|-)\s*(' + _N + r')\s*(' + _U + r')', re.I)
    for m in list(range_pattern.finditer(work)):
        if 'amount_min_wan' in item:
            raise ValueError('multiple amount ranges')
        item['amount_min_wan'] = _amount(f'{m[1]}{m[2] or m[4]}')
        item['amount_max_wan'] = _amount(f'{m[3]}{m[4]}')
        if item['amount_min_wan'] > item['amount_max_wan']:
            raise ValueError('reversed amount range')
        work = _blank(work, m.start(), m.end())
    ticket_pattern = re.compile(
        r'(?:(?:单笔\s*)?(' + _A + r'|(?<![\d.])(?:\d{1,3}(?:,\d{3})+|[5-9]\d|[1-9]\d{2,})(?![\d.]))\s*(?:起步|起量|起(?!息|算|点|始|止|效)|以上)'
        r'|(?:起量|起点|最低|至少|最少)\s*[:：]?\s*(' + _A + r'))', re.I)
    for m in list(ticket_pattern.finditer(work)):
        if 'min_ticket_wan' in item:
            raise ValueError('multiple ticket thresholds')
        item['min_ticket_wan'] = _amount(m[1] or m[2])
        work = _blank(work, m.start(), m.end())
    for m in list(_AMOUNT.finditer(work)):
        if 'amount_wan' in item:
            ticket = re.search(r'单笔\s*$', work[:m.start()])
            if not ticket or 'other_requirements_raw' in item:
                raise ValueError('unpaired amounts')
            item['other_requirements_raw'] = text[ticket.start():m.end()]
            work = _blank(work, ticket.start(), m.end())
        else:
            item['amount_wan'] = _amount(m[0])
            work = _blank(work, m.start(), m.end())
    if 'amount_wan' not in item and 'amount_min_wan' not in item:
        amt_scan = before_tenor
        if (direction in ('借', '出') and (subject_match or cp_match)
                and not re.search(r'借|出|融入|融出|收|隔夜|O/N|[1-9]\d*\s*(?:[DdMm天日]|个月)', amt_scan, re.I)):
            anchor = subject_match or cp_match
            if anchor.end() > 0 and amt_scan[anchor.end() - 1] == ' ':
                amt_scan = amt_scan[:anchor.end() - 1] + direction + amt_scan[anchor.end():]
        bare_amts, _ = amount_expression_spans(amt_scan, domain='money')
        for a, b, total, _ in bare_amts:
            tok = work[a:b].translate(_AMT_ASCII).strip()
            if not tok or not re.fullmatch(r'0\.\d{1,4}', tok):
                continue
            if 'amount_wan' in item:
                raise ValueError('unpaired amounts')
            item['amount_wan'] = total
            work = _blank(work, a, b)
    for m in list(_NUMBER.finditer(work)):
        raw = m[0].strip()
        field = 'rate_pct' if '.' in raw or raw.endswith('%') else 'amount_wan'
        if field == 'rate_pct' and 'amount_parts_wan' in item and not (direction or tenors or raw.endswith('%')):
            raise ValueError('unlabelled decimal following amount list')
        if field in item:
            raise ValueError('unpaired numbers')
        if field == 'amount_wan' and re.fullmatch(r'1{1,6}', raw):
            raise ValueError('presence ack not amount')
        num_val = float(raw.rstrip('%').replace(',', ''))
        if field == 'amount_wan' and num_val < 1.0:
            raise ValueError('amount below minimum 1 wan')
        item[field] = num_val
        work = _blank(work, m.start(), m.end())
    if 'amount_wan' in item and 'amount_min_wan' in item:
        raise ValueError('multiple amount representations')
    # The remaining vocabulary is structural or conversational, not silently
    # discarded business qualifiers. Unrecognised clauses must reach the model.
    fillers = r'有老板出出吗|有老板出吗|谁出|求出|快来救救我|早上好|上午好|下午好|早安|早早|支持|也能|继续|新增|再出出|开始|或者|只有|最后|还剩|一共|我要|老板|有吗|定价|方向|期限|单笔|在出|正回购|逆回购|出借|借出|融入|融出|压券|押券|对券|出|借|收|早|好|我|的|吗|起|可|只押|押|给|到|done'
    work = re.sub(fillers, '', work, flags=re.I)
    if re.sub(r'[\s，,；;:：。！!？?~～+%()（）/\\]', '', work):
        raise ValueError('unrecognised financial syntax')
    if not any(k in item for k in ('tenor', 'tenor_options', 'tenor_min', 'amount_wan', 'amount_parts_wan', 'amount_min_wan', 'rate_pct')):
        raise ValueError('no repo elements')
    if force_kind is None and not direction:
        # A bare element or amount-led tuple is not a marketed quote.
        has_tenor = bool(tenors)
        amount_first = bool(re.match(r'\s*' + _A, text, re.I))
        has_quote = (has_tenor and 'rate_pct' in item and not amount_first) or 'tenor_min' in item
        has_quote |= bool(re.search(r'最后|只有|社保|货币|定价', text))
        item['kind'] = 'REPO_QUOTE' if has_quote else 'REPO_ELEMENTS'
        if re.search(r'\bdone\b', text, re.I):
            item['kind'] = 'REPO_ELEMENTS'
    return item


def _split_line(line):
    """Split explicit tenor/price pairs, preserving a shared trailing qualifier."""
    tenors = list(_TENOR.finditer(line))
    if len(tenors) <= 1:
        return [line], ''
    starts = [0]
    for previous, current in zip(tenors, tenors[1:]):
        between = line[previous.end():current.start()]
        # An independent direction is the start of the next quote.
        directions = list(_DIRECTION.finditer(between))
        if directions:
            start = previous.end() + directions[-1].start()
            if _RATE.search(line[:tenors[0].start()]):
                prefix_rate = re.search(r'\d+\.\d+\s*%?\s*$', line[previous.end():start])
                if prefix_rate:
                    start = previous.end() + prefix_rate.start()
        else:
            start = current.start()
        starts.append(start)
    parts = [line[a:b] for a, b in zip(starts, starts[1:] + [len(line)])]
    # A suffix after the last numeric fact qualifies the same-line quote series.
    last = parts[-1]
    facts = list(_TENOR.finditer(last)) + list(_AMOUNT.finditer(last)) + list(_RATE.finditer(last))
    end = max(m.end() for m in facts)
    suffix = last[end:]
    if re.search(r'起|以上|单笔', suffix):
        suffix = ''
    if suffix and not any(_direction(p) for p in parts[1:-1]) and not _direction(last[:end]):
        parts[-1] = last[:end]
    else:
        suffix = ''
    return parts, suffix


def _price_branches(text):
    # Conditions belong to one base quote, never become independent offers.
    _, price_work = _conditions(text)
    valid_amts, invalid_amts = amount_expression_spans(price_work, domain='money')
    if invalid_amts:
        raise ValueError('invalid or ambiguous amount')
    for a, b, _, _ in valid_amts:
        price_work = _blank(price_work, a, b)
    for m in list(_AMOUNT.finditer(price_work)) + list(_TENOR.finditer(price_work)):
        price_work = _blank(price_work, m.start(), m.end())
    rates = list(_RATE.finditer(price_work))
    if len(rates) <= 1:
        return [text]
    if re.search(r'低于|小于|以上|bp', text, re.I):
        raise ValueError('ambiguous pricing conditions')
    prefix = text[:rates[0].start()]
    branches = []
    for a, b in zip(rates, rates[1:] + [None]):
        branch = text[a.start():b.start() if b else len(text)]
        if not re.search(r'单笔|给|押', branch):
            raise ValueError('prices without explicit correspondence')
        branches.append(prefix + branch)
    return branches


def parse_repo(text, *, subject_for=None):
    """Return grounded repo candidates, or None when the grammar is uncertain."""
    if not isinstance(text, str) or not text.strip():
        return None
    # Preprocessing owns numeric-only CHAT. Never intercept bond/mixed requests.
    if re.fullmatch(r'\s*[+-]?[\d.,０-９．，]+\s*', text):
        return None
    if re.search(r'\d{6,12}\.(?:IB|SH|SZ)|请.*对券|帮.*对券|借入账户|借出账户|折扣|不通过', text, re.I):
        return None
    if '对券' in text.replace('宽松对券', ''):
        return None
    # 仅把「<前档利率/数字>、<下档期限>」（如「早上好~出7d 1.5、14d 1.51~」）之间的顿号视作同句并列分隔，
    # 不改动「1.66% 出隔夜、出7D 整量」等共享利率句式（交由 fb_shared_rate 专属处理）。
    text_norm = re.sub(r'(?<=\d)\s*、\s*(?=(?:隔夜|O/?N|\d+\s*[dDmM天日月]))', ' ', text, flags=re.I)
    try:
        formal = bool(re.search(r'(?:本方户|本方账户|对手方户|本方交易员|方向|期限)\s*[:：]', text_norm)
                      or re.search(r'方向\s+(?:借|出|正回购|逆回购)', text_norm))
        if formal:
            return {'intents': ['REPO_ELEMENTS'], 'items': [
                _atom(text_norm, text, force_kind='REPO_ELEMENTS', subject_for=subject_for)]}
        global_direction = None
        try:
            global_direction = _direction(text_norm)
        except ValueError:
            pass
        # A standalone trailing collateral policy governs this paragraph.
        global_suffix = ''
        lines = text_norm.splitlines()
        if len(lines) > 1 and re.fullmatch(r'\s*压券宽松\s*', lines[-1]):
            global_suffix = lines.pop()
        blocks = []
        header = ''
        for line in re.split(r'[\n；;]', '\n'.join(lines)):
            if not line.strip():
                continue
            if re.fullmatch(r'\s*(?:(?:早安|早上好|早早|早)[~～，,！!\s]*)?(?:还)?(?:出借|借出|出|借|融入|融出|正回购|逆回购|散量|整量)\s*[:：]?\s*', line):
                header = re.sub(r'还(?=[借出])', '', line)
                continue
            if not _TENOR.search(line) and blocks and not _direction(line):
                blocks[-1][0] += '\n' + line
            else:
                blocks.append([line, header])
        if not blocks:
            return None
        items = []
        for block, heading in blocks:
            parts, suffix = _split_line(block)
            shared = ''
            first_tenor = _TENOR.search(block)
            if len(parts) > 1 and first_tenor:
                prefix = block[:first_tenor.start()]
                if not _AMOUNT.search(prefix) and not _RATE.search(prefix):
                    shared = prefix
            for index, part in enumerate(parts):
                context = heading + ' ' + (shared if index and not _direction(part) else '') + part + ' ' + suffix + ' ' + global_suffix
                for branch in _price_branches(context):
                    # Full message evidence preserves shared clauses verbatim;
                    # mixed-direction messages instead use the original block.
                    evidence = text if global_direction else (part if part in text else block)
                    if evidence not in text:
                        evidence = text
                    item = _atom(branch, evidence, global_direction,
                                 text if global_direction else None,
                                 'REPO_QUOTE' if len(blocks) > 1 or len(parts) > 1 else None,
                                 subject_for=subject_for)
                    items.append(item)
        return {'intents': list(dict.fromkeys(i['kind'] for i in items)), 'items': items}
    except (ValueError, ArithmeticError, OverflowError):
        return None
