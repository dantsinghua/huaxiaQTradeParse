"""Conservative single-message collateral lexer, embeddable in a Dify Code node.

No I/O or application imports. Explicit tables retain their valid rows and
report damaged row numbers. Mixed financing messages defer to the caller.
Omitted fields use the defaults in schemas/contract.json at the caller boundary.
"""
import csv
import re
import unicodedata
from decimal import Decimal, InvalidOperation


_CODE = re.compile(r'(\d{6,12})(?:\.([A-Za-z]{2,4}))?')
_NUMBER = r'\d+(?:\.\d+)?'
_AMOUNT = re.compile(r'(' + _NUMBER + r')\s*(kw|k|w|e|亿元|万元|亿|万|元)?', re.I)
_RATING = re.compile(r'(?:AAA|AA|A|BBB|BB|B|CCC|CC|C|D)[+-]?')
_TENOR = re.compile(r'(?:隔夜|[1-9]\d*\s*(?:[dDmM]|天|日|个月|月))')
_REQUEST = re.compile(r'(?:核?对|验|兑|看)(?:一下|一批|一波|[对验兑看下个波过完])?券|券(?:能|可以|可否|能否|麻烦|请|帮).{0,6}(?:看|验|兑|核对)(?:一下)?')
_STATUS = {'通过': '通过', '合格': '通过', '可质押': '通过', '可押': '通过', '可以押': '通过', '是': '通过',
           '不通过': '不通过', '不合格': '不通过', '不可质押': '不通过', '不可押': '不通过',
           '不可以押': '不通过', '不能押': '不通过', '否': '不通过', '未通过': '不通过',
           '没过': '不通过', '过了': '通过', '不能质押': '不通过', '可以质押': '通过',
           '押不了': '不通过', '未过': '不通过', '没通过': '不通过', '没有通过': '不通过', '通过不了': '不通过'}
_STATUS.update({prefix + '通过': '不通过' for prefix in (
    '不能', '不予', '无法', '未能', '未予', '不得', '不准', '不可以', '不允许', '不同意', '拒绝')})
_STATUS.update({prefix + '通过': '通过' for prefix in ('已', '肯定', '明确')})
_VERDICT = re.compile('|'.join(sorted((s for s in _STATUS if len(s) > 1), key=len, reverse=True)))
_PENDING = re.compile(
    r'[?？]|吗|么[啊呢]?$|是否|能否|可否|能不能|可不可以|行不行|是不是|'
    r'待(?:定|核|查|确认|复核|审批|反馈)|再(?:看|核|确认)|还没确定|不确定|未确定|'
    r'如果|假如|假设|要是|若|并非|不是|可能|听说|据说|似乎|尚未确认|未确认|'
    r'难以|很难|难说|不一定|未必|不保证|不能确定|尚未确定|待审|等批准|等通过|'
    r'(?:通过|合格|可(?:以)?押|可质押)\s*(?:不(?:行|算|对)?$|后|之后|再|才|的话|与否)|'
    r'(?:流程|审批|审核|签字|合规|风控|领导|经理|申请|额度|授信|权限|上会).{0,8}通过|'
    r'通过\s*(?:微信|邮件|系统|平台|群|电话|图片|附件|截图)')
_NO_DISCOUNT = re.compile(
    r'(?:不适用|不涉及|不支持|无需|不予|不提供|没有|暂无|无|未提供|未设置|不可用|无效|不计|不打)'
    r'(?:折扣(?:率|价)?|折算率|折|数据|数值|信息)?|N/?A|NULL|NONE|无此项', re.I)
_ACCOUNT = re.compile(
    r'(借入|借出)(?:账户|帐户|户)\s*[:：]\s*([^\n，,；;。]+?)'
    r'(?=\s*(?:(?:借入|借出)(?:账户|帐户|户)\s*[:：]|期限\s*[:：]?)|[\n，,；;。]|$)')
_HEADER = re.compile(r'债券代码|证券代码|(?:^|[\s|,])券码(?:[\s|,]|$)')
_CHECK_BOND = re.compile(
    r'(?:请|麻烦|辛苦|帮忙|帮我|帮看|再|重新|\s)*(?:核?对|验|兑|看)(?:一下|下|一批|一波)?券\s*[:：]?\s*'
    r'(?P<bond>\d{6,12}(?:\.[A-Za-z]{2,4})?)\s*[,，]?\s*'
    r'(?P<question>[^0-9\r\n，,；;]{1,24})')


def _norm(text):
    return unicodedata.normalize('NFKC', text).strip()


def collateral_uncertain(text):
    """判断单券分句是否缺少最终结论。"""
    return bool(_PENDING.search(_norm(text).strip('。!~ ')))


def collateral_conclusion(text):
    """只识别单券分句，长否定词优先，互相矛盾的表述不给出结论。"""
    if collateral_uncertain(text):
        return None
    normalized = _norm(text)
    statuses = set()
    for match in _VERDICT.finditer(normalized):
        status = _STATUS[match[0]]
        # 含非标准否定或条件修饰的短语不得按末尾肯定词放行。
        if status == '通过' and re.search(r'(?:不|未|没|难|拒绝|禁止|无法|暂缓|待)[^\d，,。；;]{0,4}$',
                                       normalized[:match.start()]):
            return None
        statuses.add(status)
    return next(iter(statuses)) if len(statuses) == 1 else None


def _cells(line):
    """Split delimiters outside parentheses; leave original cell spelling intact."""
    if '\t' in line:
        return [s.strip() for s in line.split('\t')]
    if '|' in line:
        return [s.strip() for s in re.split(r'\|+', line.strip().strip('|').rstrip(','))]
    if ',' in line and not re.search(r'\d,\d{3}(?:\D|$)', line):
        return [s.strip() for s in next(csv.reader([line.rstrip(',')], strict=True))]
    cells, start, depth = [], None, 0
    for i, char in enumerate(line):
        if char.isspace() and depth == 0:
            if start is not None:
                cells.append(line[start:i])
                start = None
            continue
        if start is None:
            start = i
        if char in '(（':
            depth += 1
        elif char in ')）':
            depth -= 1
            if depth < 0:
                raise ValueError('unbalanced parentheses')
    if depth:
        raise ValueError('unbalanced parentheses')
    if start is not None:
        cells.append(line[start:])
    return cells


def _tenor(raw):
    value = _norm(raw).replace(' ', '').upper()
    if value == '隔夜':
        return '1D'
    match = re.fullmatch(r'([1-9]\d*)(D|M|天|日|个月|月)', value)
    if not match:
        raise ValueError('unknown tenor')
    return match[1] + ('M' if match[2] in ('M', '个月', '月') else 'D')


def _amount(raw, unit=None, *, min_wan=1):
    match = _AMOUNT.fullmatch(_norm(raw))
    if not match:
        raise ValueError('unknown amount')
    units = {'k': '1000', 'kw': '1000', 'w': '1', '万': '1', '万元': '1',
             'e': '10000', '亿': '10000', '亿元': '10000', '元': '.0001'}
    has_explicit_unit = bool(match[2] or unit)
    value = Decimal(match[1]) * Decimal(units.get((match[2] or unit or '').lower(), '1'))
    result = float(value)
    if result == float('inf'):
        raise ValueError('amount overflow')
    if has_explicit_unit:
        if value <= Decimal('0'):
            raise ValueError('amount must be positive')
    elif min_wan is not None and Decimal('0') <= value < Decimal(str(min_wan)):
        raise ValueError('amount below minimum 1 wan')
    return result


def _discount(raw):
    # Labels are not discount_raw; preserve the exact numeric/discount substring.
    raw = re.sub(r'(?<=[\d%％折])[。；;，,、！!]\s*$|(?<=[%％折])\.\s*$', '', raw)
    label_ok = r'(?:折扣[价率]?|折算率|质押率|交易对手折扣|[^\s:：]+交易对手)\s*[:：]?'
    match = re.search(r'(?:打折|折扣)\s*-\s*' + _NUMBER + r'\s*[%％]?\s*$', raw)
    if match:
        prefix = raw[:match.start()].strip()
        if prefix and not re.fullmatch(label_ok, prefix):
            raise ValueError('unknown discount label')
        evidence = match[0].strip()
        value = Decimal(1) - Decimal(re.search(_NUMBER, _norm(evidence))[0]) / 100
    else:
        hit = re.search(r'(?<!不)(打\s*' + _NUMBER + r'\s*折)\s*$', raw)
        if hit:
            prefix = raw[:hit.start()].strip()
            if prefix and not re.fullmatch(label_ok, prefix):
                raise ValueError('unknown discount label')
            evidence = hit[1].strip()
            token = _norm(evidence).replace(' ', '')
            n = Decimal(re.search(_NUMBER, token)[0])
            value = n / (10 if n <= 10 else 100)
        else:
            match = re.search(r'(' + _NUMBER + r'\s*[%％折]?)\s*$', raw)
            if not match:
                raise ValueError('unknown discount')
            prefix = raw[:match.start()].strip()
            if prefix and not re.fullmatch(label_ok, prefix):
                raise ValueError('unknown discount label')
            evidence = match[1].strip()
            token = _norm(evidence).replace(' ', '')
            n = Decimal(re.match(_NUMBER, token)[0])
            value = n / (10 if n <= 10 else 100) if token.endswith('折') else (
                n / 100 if token.endswith('%') or n > 1 else n)
    if not 0 <= value <= 1:
        raise ValueError('discount out of range')
    return {'discount_raw': evidence, 'discount_ratio': float(value)}


def _set(target, key, value):
    if key in target and target[key] != value:
        raise ValueError('conflicting fields')
    target[key] = value


def _code(raw, bond):
    match = _CODE.fullmatch(_norm(raw))
    if not match:
        raise ValueError('unknown code')
    bond['bond_code'] = match[1]
    if match[2]:
        _set(bond, 'market', match[2].upper())


def _perpetual(raw):
    if '非永续' in raw or '不永续' in raw:
        return False
    if '永续' in raw:
        return True
    raise ValueError('unknown perpetual value')


def _name(bond, raw):
    bond['bond_name_raw'] = raw
    if '永续' in raw:
        _set(bond, 'perpetual_flag', _perpetual(raw))


def _column(raw):
    name = _norm(raw)
    exact = {'序号': 'index', '债券代码': 'code', '证券代码': 'code', '券码': 'code',
             '债券名称': 'name', '债券简称': 'name', '证券名称': 'name', '简称': 'name',
             '交易市场': 'market', '市场': 'market', '是否可质押': 'status', '是否可押': 'status',
             '结果': 'status', '校验结果': 'status', '验券结果': 'status', '兑券结果': 'status', '对券结果': 'status',
             '折扣': 'discount', '折扣价': 'discount', '折扣率': 'discount', '折算率': 'discount', '质押率': 'discount',
             '主体评级': 'rating', '债项评级': 'rating', '评级': 'rating',
             '是否永续': 'perpetual', '交易对手等级': 'grade',
             '原因': 'reason', '不通过原因': 'reason', '借入账户': 'borrower', '借出账户': 'lender',
             '期限': 'tenor'}
    if name in exact:
        return (exact[name], None)
    match = re.fullmatch(r'(券面金额|券面|面额|面值|折后金额|数量)(?:\((万元|亿元|万|亿|元|张|手)\))?', name)
    if match:
        field = 'quantity' if match[1] == '数量' else ('discounted' if match[1] == '折后金额' else 'face')
        return (field, match[2])
    raise ValueError('unknown column')


def _table_row(cells, columns):
    # Whitespace tables can omit rating entirely. Only this typed, unambiguous
    # hole is recoverable; do not slide arbitrary columns to make a row fit.
    if len(cells) == len(columns) - 1:
        for i, (kind, _) in enumerate(columns):
            if kind == 'rating' and i < len(cells) and '永续' in cells[i]:
                cells = cells[:i] + [''] + cells[i:]
                break
    if len(cells) == len(columns) - 1 and columns[-1][0] == 'discount' and any(
            kind == 'status' and _STATUS.get(_norm(raw)) == '不通过'
            for raw, (kind, _) in zip(cells, columns)):
        cells = cells + ['']
    if len(cells) != len(columns):
        raise ValueError('column count mismatch')
    bond, group = {}, {}
    rejected = any(kind == 'status' and _STATUS.get(_norm(raw)) == '不通过'
                   for raw, (kind, _) in zip(cells, columns))
    for raw, (kind, unit) in zip(cells, columns):
        value = _norm(raw)
        if kind == 'index':
            if not value.isdecimal():
                raise ValueError('unknown index')
        elif kind == 'code':
            _code(raw, bond)
        elif kind == 'name':
            if not raw:
                raise ValueError('empty name')
            _name(bond, raw)
        elif kind == 'status':
            _set(bond, 'eligibility', _STATUS[value])
        elif kind == 'discount':
            if value not in ('', '-', '--', '—', '/') and not (rejected and _NO_DISCOUNT.fullmatch(value)):
                bond.update(_discount(raw))
        elif kind == 'market':
            markets = {'银行间市场': 'IB', '银行间': 'IB', '上海证券交易所': 'SH', '深圳证券交易所': 'SZ'}
            market = markets.get(value, value.upper())
            if not re.fullmatch(r'[A-Z]{2,4}', market):
                raise ValueError('unknown market')
            _set(bond, 'market', market)
        elif kind == 'rating':
            if value not in ('', '-', '--'):
                if not _RATING.fullmatch(value):
                    raise ValueError('unknown rating')
                bond['rating'] = value
        elif kind == 'perpetual':
            flag = {'是': True, '否': False}.get(value)
            _set(bond, 'perpetual_flag', _perpetual(value) if flag is None else flag)
        elif kind in ('face', 'discounted'):
            bond['face_amount_wan' if kind == 'face' else 'discounted_amount_wan'] = _amount(raw, unit)
        elif kind == 'quantity':
            if not re.fullmatch(_NUMBER, value):
                raise ValueError('unknown quantity')
            bond['quantity'] = _amount(raw, min_wan=0)
            if unit:
                bond['quantity_unit'] = unit
        elif kind == 'reason':
            if raw:
                bond['reason_raw'] = raw
        elif kind == 'grade':
            group['counterparty_grade_raw'] = raw
        elif kind in ('borrower', 'lender'):
            group[kind + '_account_raw'] = raw
        elif kind == 'tenor':
            group['tenor'] = _tenor(raw)
    if 'bond_code' not in bond:
        raise ValueError('missing code')
    return bond, group


def _looks_name(token):
    return bool(re.match(r'\d{2,4}[^\W\d_]', _norm(token))) and not (
        _AMOUNT.fullmatch(_norm(token)) or _TENOR.fullmatch(_norm(token)))


def _split_plain_cell(cell):
    """拆分分隔行内合在同一格里的券名/结论/折扣（保护带 \\x00 的原始内部空格）。"""
    parts = [cell]
    changed = True
    while changed:
        changed = False
        nxt = []
        for tok in parts:
            m_disc = re.match(
                r'^(.+?)\s+((?:打折|折扣)\x00*-\x00*' + _NUMBER + r'\s*[%％]?'
                r'|(?<!不)打\x00*' + _NUMBER + r'\x00*折'
                r'|(?:折扣[价率]?|折算率|质押率)' + _NUMBER + r'\s*[%％折]?'
                r'|' + _NUMBER + r'\s*[%％折])$',
                tok,
            )
            if m_disc and not re.fullmatch(
                r'(?:折扣[价率]?|折算率|质押率|交易对手折扣|[^\s:：]+交易对手)\s*[:：]?',
                m_disc[1].strip(),
            ):
                nxt.extend([m_disc[1].strip(), m_disc[2].strip()])
                changed = True
                continue
            m_tail_v = re.match(r'^(.+?)\s+(' + _VERDICT.pattern + r')$', tok)
            if m_tail_v:
                nxt.extend([m_tail_v[1].strip(), m_tail_v[2].strip()])
                changed = True
                continue
            m_head_v = re.match(r'^(' + _VERDICT.pattern + r')\s+(.+)$', tok)
            if m_head_v:
                nxt.extend([m_head_v[1].strip(), m_head_v[2].strip()])
                changed = True
                continue
            nxt.append(tok)
        parts = nxt
    return parts


def _plain_cells(line):
    # 仅合并有明确标签的折扣，不能把独立数值当比例。
    line = re.sub(r'^(?:更正为|更正|纠正|修正|改为|改成)\s*[:：]?\s*', '', line)
    # 送券话术后只有裸码时，保留完整名单交给主数据核实，不能把第二个券码当第一只的面额。
    line = re.sub(r'^(?:请|麻烦|辛苦|帮我|帮忙|再|重新|一批|新一批|\s)*(?:[对兑验看]券|券清单|债券清单|押券)'
                  r'(?:结果)?\s*[:：]?\s*(?=\d{6,12}\.[A-Za-z]{2,4})', '', line)
    line = re.sub(r'(?<=\d)[ ]*(?:改为|更正为|改成)[ ]*', ' ', line)
    line = re.sub(r'(\d{6,12}(?:\.[a-zA-Z]{2,4})?)[ ]*[:：]?[ ]*(?:改为|更正为|改成)?(?='
                  + _VERDICT.pattern + r'|折扣|打折|(?<!不)打[ ]*' + _NUMBER + r'[ ]*折)', r'\1 ', line)
    line = re.sub(r'((?:折扣[价率]?|折算率|质押率))[ ]*[:：]?[ ]*(?=\d)', r'\1', line)
    # 粘连写法（如 21湖南发展MTN002打折-5 / MTN002打95折）切分为独立单元；
    # 同时保护 "打折 -5" / "打 9.5 折" 内部空格不被拆断且保留原样证据。
    line = re.sub(r'(?<!\s)(?=(?:打折|折扣)[ ]*-[ ]*\d|(?<!不)打[ ]*' + _NUMBER + r'[ ]*折)', ' ', line)
    line = re.sub(
        r'(?:打折|折扣)[ ]*-[ ]*(?=\d)|(?<!不)打[ ]*' + _NUMBER + r'[ ]*折',
        lambda m: m.group(0).replace(' ', '\x00'),
        line,
    )
    raw_cells = _cells(line.strip(' 。！!'))
    cells = [
        tok.replace('\x00', ' ')
        for cell in raw_cells
        for tok in _split_plain_cell(cell)
    ]
    # 先识别券码(简称)，使后续裸数的处理与用空格分隔的简称一致。
    expanded = []
    for cell in cells:
        match = re.fullmatch(r'(\d{6,12}(?:\.[A-Za-z]{2,4})?)[(（](.+)[)）]', cell)
        expanded.extend(match.groups() if match else [cell])
    return expanded


def _request_rows(cells):
    """无表头送券时，保留可能为第二只券的裸码，未注明用途的小数值不作折扣。"""
    starts = [i for i, cell in enumerate(cells) if _CODE.fullmatch(_norm(cell))]
    if not starts:
        return [cells], False
    unclear = any('.' not in _norm(cells[i]) for i in starts[1:])
    rows = []
    for n, start in enumerate(starts):
        end = starts[n+1] if n+1 < len(starts) else len(cells)
        row = cells[:start + 1] if n == 0 else [cells[start]]
        for cell in cells[start+1:end]:
            value = _norm(cell)
            if re.fullmatch(_NUMBER, value) and Decimal(value) <= 100:
                unclear = True
            else:
                row.append(cell)
        rows.append(row)
    return rows, unclear


def _plain_row(cells, line, contextual=False):
    bond, group = {}, {}
    positions = [i for i, token in enumerate(cells) if _CODE.fullmatch(_norm(token))]
    if positions:
        pos = positions[0]
        _code(cells[pos], bond)
        before, after = cells[:pos], cells[pos+1:]
    elif contextual and len(cells) >= 2 and _looks_name(cells[0]) and any(
            _norm(c) in _STATUS or re.match(r'折扣|折算率|质押率|打折|(?<!不)打\s*\d+(?:\.\d+)?\s*折$|\d+(?:\.\d+)?[%％折]$', _norm(c))
            for c in cells[1:]):
        _name(bond, cells[0])
        before, after = [], cells[1:]
    else:
        raise ValueError('missing code')
    # An account prefix is a structural column preceding a name, never an
    # account-name whitelist. Status-first formats use the same layout.
    if before and _looks_name(before[-1]):
        _name(bond, before.pop())
        while before and _norm(before[0]) in _STATUS:
            _set(bond, 'eligibility', _STATUS[_norm(before.pop(0))])
        if before:
            if any(_norm(t) in _STATUS for t in before):
                raise ValueError('ambiguous account prefix')
            # Preserve spacing in a multiword account value as original evidence.
            account = line[line.index(before[0]):line.index(bond['bond_name_raw'])].strip()
            if re.search(r'发单|融资|利率|报价|(?:^|\s)\d+(?:\.\d+)?(?:\s|$)', account):
                raise ValueError('mixed financing prefix')
            group['lender_account_raw'] = account
            before = []
    elif after and _looks_name(after[0]):
        _name(bond, after.pop(0))
    for raw in before + after:
        token = _norm(raw)
        if token in _STATUS:
            _set(bond, 'eligibility', _STATUS[token])
        elif _TENOR.fullmatch(token):
            _set(group, 'tenor', _tenor(token))
        elif _RATING.fullmatch(token):
            _set(bond, 'rating', token)
        elif re.fullmatch(r'(?:非|不)?永续(?:债)?', token):
            _set(bond, 'perpetual_flag', _perpetual(token))
        elif re.fullmatch(r'(?:票面利率|票息|票面)[:：]?' + _NUMBER + r'[%％]?', token):
            continue
        elif re.fullmatch(r'(?:面额|面值|券面(?:金额)?)[:：]?' + _NUMBER + r'(?:kw|k|w|e|亿元|万元|亿|万|元)?', token, re.I):
            amount = re.sub(r'^(?:面额|面值|券面(?:金额)?)[:：]?', '', token)
            _set(bond, 'face_amount_wan', _amount(amount))
        elif _AMOUNT.fullmatch(token) and (
                _AMOUNT.fullmatch(token)[2] or Decimal(token) > 100):
            if not _AMOUNT.fullmatch(token)[2] and '.' in token:
                raise ValueError('ambiguous decimal amount')
            _set(bond, 'face_amount_wan', _amount(token))
        elif re.fullmatch(_NUMBER, token) and not (bond.get('bond_name_raw') and bond.get('market')):
            raise ValueError('unlabelled number')
        else:
            discount = _discount(raw)
            for key, value in discount.items():
                _set(bond, key, value)
    return bond, group


def _specific_check(text):
    query = _CHECK_BOND.fullmatch(text.strip())
    if not query:
        return None
    tail = query['question']
    if (re.search(r'怎么|如何|为什么|流程|审批|取消|撤回|不用|不需要|明天|稍后|后天|稍等', tail)
            or not re.search(r'押|通过|合格|准入', tail)
            or not re.search(r'吗|么|嘛|呢|能不能|可不可以|否|没有|了没|不[。！!~～]*$|[?？]', tail)):
        return None
    return query['bond']


def _request_kind(text):
    if re.search(r'(?:不用|不必|无需|不要|别|不需要|暂不|不再|没有|取消|撤销|撤回|还没).{0,5}(?:对|验|兑|看).*券|'
                 r'(?:^|[\s，,])不[对验兑看]券|(?:对|验|兑|看).*券.{0,3}(?:取消|不用了|撤销|撤回|不需要)', text):
        return 'negation'
    if re.search(r'(?:对|验|兑|看)(?:过|完)券|(?:对|验|兑|看)券.{0,3}(?:完成|好了|结束|完毕|过了)|已(?:经)?(?:对|验|兑|看)券', text):
        return 'completed'
    if re.search(r'明天|后天|一会|稍后|回头|待会|等会|晚点|(?:我|我们)发.{0,3}(?:对|验|兑|看)券', text):
        return 'future'
    if _specific_check(text):
        return 'request'
    if re.search(r'哪个|哪种|怎么|如何|是否(?!可(?:质)?押)|能否|可否|(?:对|验|兑|看)券(?:不(?!通过|可|能|合格)|吗|[?？])|'
                 r'(?:宽松|严格|须|需|可)[对验兑]券[。！!]*$|贴你|非现金.{0,2}吧', text):
        return 'consultation'
    return 'request'


def parse_collateral(text, *, contextual=False, request_list=False):
    """Return contract-shaped extraction, or None for an incomplete/uncertain parse."""
    if not isinstance(text, str) or not text.strip():
        return None
    source = text.strip()
    if contextual:
        # 已明确要求核验且点名具体券时，后置问题是请求内容，不代表已得出结论。
        query = _specific_check(source)
        if query:
            bond = {'evidence_text': source}
            _code(query, bond)
            return {'intents': ['COLLATERAL_REQUEST'], 'items': [
                {'kind': 'COLLATERAL_REQUEST', 'request_kind': 'request', 'evidence_text': source, 'bond_items': [bond]}]}
        short = re.fullmatch(r'(?:折扣[率价]?|折算率|质押率)\s*(?:改为|改成|调整为|[:：])?\s*('
                             + _NUMBER + r'\s*[%％折]?)\s*[。！!]?', source)
        if short:
            try:
                discount = _discount(short[1])
            except (ValueError, InvalidOperation):
                return None
            return {'short_scope': 'discount', 'intents': ['COLLATERAL_RESULT'], 'items': [
                {'kind': 'COLLATERAL_RESULT', 'evidence_text': source, 'bond_items': [discount]}]}
    if re.fullmatch(r'[\d.\s]+', source) and '\n' not in source:
        return None
    # Financing needs another parser. Never claim a partial collateral-only hit.
    if re.search(r'(?:借|出|融入|融出)\s*(?:资金|隔夜|\d)', source):
        return None
    request = bool(_REQUEST.search(source))
    # A result heading is not itself an imperative request.
    request_text = re.sub(r'(?:验券|对券|兑券|看券)结果', '', source)
    request = request and bool(_REQUEST.search(request_text))
    table_present = bool(_HEADER.search(source))
    if not table_present:
        if re.search(r'(?:通过|合格|质押|可(?:以)?押|不能押)[ \t]*(?:吗|么|不[?？]|[?？])', source):
            return None
        if re.search(r'(?:如果|假如|假设|要是|若能|能否|可否|不是|并非|待确认)[^\n；;]*(?:可(?:以)?押|不能押|可质押)', source):
            return None
    groups, context, columns = [], {}, None
    header, header_line = None, None
    problems = {}
    request_kind = _request_kind(request_text) if request else None
    if contextual and request and request_kind != 'request':
        return {'intents': ['COLLATERAL_REQUEST'], 'items': [
            {'kind': 'COLLATERAL_REQUEST', 'request_kind': request_kind, 'bond_items': [], 'evidence_text': source}]}
    try:
        lines = source.splitlines()
        if contextual and not table_present:
            lines = re.split(r'[\n；;]+', source)
        for line_number, original in enumerate(lines, 1):
            line = original.strip()
            if not line or re.fullmatch(r'\[/pic/[^\]]+\]', line):
                continue
            # Remove metadata only from this working copy. Evidence uses source.
            accounts = list(_ACCOUNT.finditer(line))
            if accounts and header_line:
                context, columns, header, header_line = {}, None, None, None
            for match in accounts:
                key = 'borrower_account_raw' if match[1] == '借入' else 'lender_account_raw'
                account = match[2].strip()
                if re.search(r'\d+(?:\.\d+)?\s*(?:[%％]|亿元?|万元?|kw\b|e\b)|发单|融资|利率|报价', account, re.I):
                    return None
                context[key] = account
            if accounts:
                line = _ACCOUNT.sub('', line).strip(' ，,；;。')
            term = re.search(r'期限\s*[:：]?\s*(' + _TENOR.pattern + ')', line)
            if term:
                context['tenor'] = _tenor(term[1])
                line = (line[:term.start()] + line[term.end():]).strip(' ，,；;。')
            account_type = re.search(r'(?:账户|帐户)类型\s*[:：]\s*([^，,；;。]+)', line)
            if account_type:
                if not request:
                    return None
                context['account_type_raw'] = account_type[1].strip()
                line = (line[:account_type.start()] + line[account_type.end():]).strip(' ，,；;。')
            if not line:
                continue
            # Headings define column meanings and units instead of value guesses.
            if _HEADER.search(line):
                header, header_line = original.strip(), line_number
                try:
                    columns = [_column(c) for c in _cells(line)]
                    if len({kind for kind, _ in columns}) != len(columns):
                        raise ValueError('repeated column')
                except (ValueError, csv.Error):
                    if not contextual:
                        return None
                    columns = []
                    problems[header_line] = ['COLLATERAL_ROW_UNRESOLVED:' + str(line_number)]
                continue
            if columns == []:
                # 列头无法辨认时禁用无表头猜测，下一张独立表照常解析。
                problems[header_line].append('COLLATERAL_ROW_UNRESOLVED:' + str(line_number))
                continue
            if _REQUEST.search(line) and not re.search(r'(?<!\d)\d{6,12}(?!\d)', line):
                # Requests may retain collateral conditions in evidence, but a
                # financing clause must not disappear into request evidence.
                if re.search(r'\d|隔夜|发单|融资|利率|报价|发.{0,20}户', line):
                    return None
                continue
            if columns:
                try:
                    entries = [_table_row(_cells(line), columns)]
                except (ValueError, KeyError, InvalidOperation, csv.Error, OverflowError):
                    problems.setdefault(header_line, []).append('COLLATERAL_ROW_UNRESOLVED:' + str(line_number))
                    continue
            else:
                cells = _plain_cells(line)
                rows, unclear = _request_rows(cells) if request or request_list else ([cells], False)
                if unclear:
                    problems.setdefault(None, []).append('COLLATERAL_ROW_UNRESOLVED:' + str(line_number))
                entries = [_plain_row(row, line, contextual) for row in rows]
            for bond, row_group in entries:
                bond['evidence_text'] = original.strip()
                metadata = dict(context)
                metadata.update(row_group)
                if request and 'counterparty_grade_raw' in metadata:
                    return None
                if not groups or groups[-1][0] != metadata or groups[-1][2]['header_line'] != header_line:
                    groups.append((metadata, [], {'header': header, 'header_line': header_line, 'row_numbers': [],
                                                  'status_column': bool(columns and ('status', None) in columns)}))
                groups[-1][1].append(bond)
                groups[-1][2]['row_numbers'].append(line_number)
        if not groups:
            if contextual and problems:
                return {'intents': [], 'items': [], 'issues': [code for codes in problems.values() for code in codes]}
            if not request or problems:
                return None
            groups = [(context, [], {})]
        items, tables = [], []
        for metadata, bonds, table in groups:
            result = any('eligibility' in b or 'discount_raw' in b for b in bonds)
            kind = 'COLLATERAL_RESULT' if result else ('COLLATERAL_REQUEST' if request else 'BOND_LIST')
            item = {'kind': kind, 'evidence_text': source, **metadata, 'bond_items': bonds}
            if kind == 'COLLATERAL_REQUEST':
                if 'counterparty_grade_raw' in metadata:
                    return None
                item['request_kind'] = request_kind
            elif 'account_type_raw' in metadata:
                return None
            items.append(item)
            if table.get('header_line'):
                table['issues'] = problems.get(table['header_line'], [])
                tables.append(table)
            else:
                tables.append(None)
        parsed = {'intents': list(dict.fromkeys(i['kind'] for i in items)), 'items': items}
        if any(tables):
            parsed['tables'] = tables
        if problems:
            parsed['issues'] = [code for codes in problems.values() for code in codes]
        return parsed
    except (ValueError, KeyError, InvalidOperation, csv.Error, OverflowError):
        return None
