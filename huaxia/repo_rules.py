"""Conservative, standalone repo grammar for a Dify Code node.

Only lexical tokens and explicit clause relationships are interpreted. Unknown
syntax returns None for the caller's model fallback. Transport perspective and
the completed contract defaults belong to the guard, not this parser.
"""
import re
from decimal import Decimal


_N = r'(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?'
_U = r'(?:kw|k|w|e|亿元|万元|亿|万|元)'
_A = _N + r'\s*' + _U
_T = r'(?:隔夜|O/N|[1-9]\d*\s*(?:个月|[dDmM天日月]))'
_TENOR = re.compile(
    r'(?:隔夜|[1-9]\d*\s*(?:[dDmM天日月])?)\s*[-到至]\s*' + _T
    + r'|' + _T + r'(?:\s*(?:或|/)\s*' + _T + r')*', re.I)
_AMOUNT = re.compile(_A, re.I)
_PARTS = re.compile(r'(' + _N + r'\s*(?:' + _U + r')?)(?:\s*\+\s*' + _N + r'\s*(?:' + _U + r')?)+', re.I)
_NUMBER = re.compile(_N + r'\s*%?')
_DIRECTION = re.compile(
    r'(?<!不)(?<!没)(?<!未)(?<!非)(?:正回购|逆回购)|'
    r'(?<!不)(?<!没)(?<!未)(?:出借|借出|融入|融出|(?<!出)借(?!出|期))|'
    r'(?<!发)(?<!不)(?<!没)(?<!未)(?<!借)出(?=$|[\s，,；;:：\d]|给|资金|隔夜|宽松|整量|信用|存单|利率|上清|中债|在账|国股|地方|二级|社保|货币|早还)|'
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
_TAG = re.compile(r'单笔整量|大整量|整量起|整量|不接受散量|散量|在账款|在账|在库|宽松|可早到账|一笔出|一笔|早还|上午还款|整')
_RATE = re.compile(r'(?<![\d.])(?:\d+\.\d+\s*%?|\d+\s*%)')


def _blank(text, start, end):
    return text[:start] + ' ' * (end - start) + text[end:]


def _wan(number, unit='w'):
    factors = {'k': '.1', 'kw': '1000', 'w': '1', 'e': '10000',
               '元': '.0001', '万': '1', '万元': '1', '亿': '10000', '亿元': '10000'}
    return float(Decimal(number.replace(',', '')) * Decimal(factors[unit.lower()]))


def _amount(raw):
    match = re.fullmatch(r'(' + _N + r')\s*(' + _U + r')?', raw.strip(), re.I)
    if not match:
        raise ValueError('amount syntax')
    return _wan(match[1], match[2] or 'w')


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
            item[field] = _wan(m[2], m[3] or m[1] or 'w') if field == 'amount_wan' else float(m[1])
            work = _blank(work, m.start(), m.end())
    before_metadata = work
    meta, work = _metadata(work)
    item.update(meta)
    # Amount lists inherit only an explicit shared trailing unit. Do not sum.
    for m in list(_PARTS.finditer(before_metadata)):
        if 'amount_parts_wan' in item:
            raise ValueError('multiple amount lists')
        parts = re.split(r'\s*\+\s*', m[0].strip())
        tail = re.fullmatch(r'(' + _N + r')\s*(' + _U + r')', parts[-1], re.I)
        if not tail:
            if not all(re.fullmatch(r'\d+(?:,\d{3})*', p.strip()) for p in parts):
                raise ValueError('amount list without shared unit')
            shared_unit = 'w'
        else:
            shared_unit = tail[2]
        values = []
        for part in parts:
            token = re.fullmatch(r'(' + _N + r')\s*(' + _U + r')?', part.strip(), re.I)
            if not token[2] and shared_unit.lower() in ('e', '亿', '亿元') and float(token[1].replace(',', '')) >= 100:
                raise ValueError('ambiguous mixed amount scales')
            values.append(_wan(token[1], token[2] or shared_unit))
        item['amount_parts_wan'] = values
        work = _blank(work, m.start(), m.end())
    range_pattern = re.compile(r'(' + _N + r')\s*(' + _U + r')?\s*(?:到|至|-)\s*(' + _N + r')\s*(' + _U + r')', re.I)
    for m in list(range_pattern.finditer(work)):
        if 'amount_min_wan' in item:
            raise ValueError('multiple amount ranges')
        item['amount_min_wan'], item['amount_max_wan'] = _wan(m[1], m[2] or m[4]), _wan(m[3], m[4])
        if item['amount_min_wan'] > item['amount_max_wan']:
            raise ValueError('reversed amount range')
        work = _blank(work, m.start(), m.end())
    ticket_pattern = re.compile(r'(?:单笔\s*)?(' + _A + r'|\d+(?:,\d{3})*)\s*(?:起|以上)', re.I)
    for m in list(ticket_pattern.finditer(work)):
        if 'min_ticket_wan' in item:
            raise ValueError('multiple ticket thresholds')
        item['min_ticket_wan'] = _amount(m[1])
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
    for m in list(_NUMBER.finditer(work)):
        raw = m[0].strip()
        field = 'rate_pct' if '.' in raw or raw.endswith('%') else 'amount_wan'
        if field in item:
            raise ValueError('unpaired numbers')
        item[field] = float(raw.rstrip('%').replace(',', ''))
        work = _blank(work, m.start(), m.end())
    if 'amount_wan' in item and ('amount_parts_wan' in item or 'amount_min_wan' in item):
        raise ValueError('multiple amount representations')
    # The remaining vocabulary is structural or conversational, not silently
    # discarded business qualifiers. Unrecognised clauses must reach the model.
    fillers = r'有老板出出吗|有老板出吗|谁出|求出|快来救救我|也能|继续|新增|再出出|开始|或者|只有|最后|还剩|一共|我要|老板|有吗|定价|方向|期限|单笔|在出|正回购|逆回购|出借|借出|融入|融出|压券|押券|对券|出|借|收|早|好|我|的|吗|起|可|只押|押|给|到|done'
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
    for m in list(_PARTS.finditer(price_work)):
        price_work = _blank(price_work, m.start(), m.end())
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


def parse_repo(text: str, *, subject_for=None) -> dict | None:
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
    try:
        formal = bool(re.search(r'(?:本方户|本方账户|对手方户|本方交易员|方向|期限)\s*[:：]', text)
                      or re.search(r'方向\s+(?:借|出|正回购|逆回购)', text))
        if formal:
            return {'intents': ['REPO_ELEMENTS'], 'items': [
                _atom(text, text, force_kind='REPO_ELEMENTS', subject_for=subject_for)]}
        global_direction = None
        try:
            global_direction = _direction(text)
        except ValueError:
            pass
        # A standalone trailing collateral policy governs this paragraph.
        global_suffix = ''
        lines = text.splitlines()
        if len(lines) > 1 and re.fullmatch(r'\s*压券宽松\s*', lines[-1]):
            global_suffix = lines.pop()
        blocks = []
        header = ''
        for line in re.split(r'[\n；;]', '\n'.join(lines)):
            if not line.strip():
                continue
            if re.fullmatch(r'\s*(?:出借|借出|出|借|融入|融出|正回购|逆回购|散量|整量)\s*[:：]?\s*', line):
                header = line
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
