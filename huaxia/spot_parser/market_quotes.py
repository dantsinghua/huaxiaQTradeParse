"""现券私域盘口、批量报价、表格做市与分组报价解析（parse_market_quotes）。"""
from __future__ import annotations

import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.amount_expression import AMOUNT_NUMBER_PATTERN, AMOUNT_UNIT_PATTERN, amount_expression_spans
    from huaxia.spot_parser.constants import (
        BOND_CODE_FULL_RE, BOND_NAME_QUOTE_RE, BOND_YEAR_PAT, RATING_TOKEN_RE, SETTLEMENT_DATE_TOKEN_RE,
        SETTLEMENT_TOKEN_RE, TENOR_TOKEN_RE, _BOOK_UNIT, _COMPLETE_BOND_NAME, _DIRECTED_PROPOSAL_RE,
        _MARKET_AMOUNT, _SIDE_WORD_RE, _TABLE_CODE_RE, _bond_name_matches, _extract_broker, norm_spot_text,
        split_code_market, strip_broker_decor, strip_placeholder_noise,
    )
    from huaxia.spot_parser.volumes_and_prices import (
        _align_price_columns, _market_price_atom, _price_candidates, _price_error, _price_result,
        _put_market_prices, parse_single_volume, parse_volume_expr, resolve_shorthand_yield,
    )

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
        r'(' + BOND_YEAR_PAT + r'[\u4e00-\u9fffA-Za-z0-9()（）]{3,22})\s+'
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


# 盘口只在数量位接受空档和加号。先识别整段，再交给 parse_volume_expr 汇总实际分笔。
_BOOK_NUMBER = r'(?:\d{1,3}(?:,\d{3})+|\d+)'

_BOOK_SIZE_PART = rf'(?:--|{_BOOK_NUMBER}(?:\.\d+)?\s*{_BOOK_UNIT}|{_BOOK_NUMBER}(?:\.00)?)\*{{0,2}}'

_BOOK_SIZE = rf'{_BOOK_SIZE_PART}(?:\+{_BOOK_SIZE_PART})*(?![A-Za-z0-9.%+*])'

_BOOK_LOT = re.compile(
    rf'(?<![\d.A-Za-z])({_BOOK_NUMBER}(?:\.\d+)?(?:[ \t]*{AMOUNT_UNIT_PATTERN})?)'
    r'\*{0,2}(?:[ \t]*(\([^()\n]{1,32}\)|行权(?!日)|到期(?!日)|净价|全价|收益率))?\*{0,2}(?![\d.%A-Za-z])', re.I,
)


def _book_lot_terms(text):
    """先将同侧每项的批注绑定到数量，再让盘口语法按原先顺序拆左右两侧。

    注：准入正则包含「换券」是为了剥除 (*,换券) 等交易装饰括号以便同侧加号求和；
    仅当各项定价/行权条件（行权/到期、净价/全价）存在差异时，才在 _apply_book_lots 中拆分 volume_lots。
    """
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


_TIMED_EX = r'(?:\(\s*\*?\s*[,，]?\s*(?:行权|到期)\s*\)|行权(?!日)|到期(?!日))'

_TIMED_VOL = rf'(?:\d{{1,3}}(?:,\d{{3}})+(?:\.\d+)?|\d+(?:\.\d+)?\s*{_BOOK_UNIT}|[1-9]\d{{2,5}})\*?'

_TIMED_QUOTE_RE = re.compile(
    rf'(?<![0-9])\d{{1,2}}:\d{{2}}:\d{{2}}\s+(?:'
    rf'(?P<p1>\d{{1,2}}\.\d+)\*?%?\s*(?P<e1>{_TIMED_EX})?\s*(?P<s1>ofr|offer|bid)(?![A-Za-z])(?:\s*(?P<v1>{_TIMED_VOL}))?(?:\s*(?P<e2>{_TIMED_EX}))?'
    rf'|(?P<s2>ofr|offer|bid)(?![A-Za-z])(?:\s+(?P<p2>\d{{1,2}}\.\d+)\*?%?(?:\s*(?P<e3>{_TIMED_EX}))?(?:\s*(?P<v2>{_TIMED_VOL}))?(?:\s*(?P<e4>{_TIMED_EX}))?'
    rf'|\s+(?P<v3>{_TIMED_VOL})(?:\s*(?P<e5>{_TIMED_EX}))?|\s*(?P<e6>{_TIMED_EX}))?)\s*$',
    re.I,
)


def _parse_timed_quote_tail(text: str) -> dict | None:
    """识别并提取行尾时间戳更新（兼容价格在前/方向在前/仅方向/带星号/带行权）。"""
    m = _TIMED_QUOTE_RE.search(text or '')
    if not m:
        return None
    rp = m['p1'] or m['p2']
    price = float(rp) if rp is not None else None
    if price is not None and not (0.3 <= price <= 15.0):
        return None
    rex = m['e1'] or m['e2'] or m['e3'] or m['e4'] or m['e5'] or m['e6'] or ''
    return {
        'start': m.start(),
        'side': _market_side(m['s1'] or m['s2']),
        'price': price,
        'vol': m['v1'] or m['v2'] or m['v3'],
        'exercise_flag': '行权' if '行权' in rex else ('到期' if '到期' in rex else None),
    }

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
        tenor_in_line = TENOR_TOKEN_RE.search(line)
        if heading or decorated or (code and (
            (tenor_in_line and (
                re.search(r'(?:卖出|买入)(?:\s|$|\d)', line)
                or (re.search(r'\d{4}[-/.]\d{1,2}[-/.]\d{1,2}|中债估值', line)
                    and re.search(r'(?:\d{1,3}(?:,\d{3})+|\d+(?:\.\d+)?\s*(?:kw?|ed?|w|万|亿))', line[code.end():], re.I))
            ))
            or _size_first_quote(line, code)
            # 每行自带券码及双边价格时（且期限未前置在券码之前），不能把第二行吞作第一行的元数据。
            or ((not tenor_in_line or code.start() < tenor_in_line.start())
                and re.search(r'(?<![\d.])\d{1,3}\.\d+[%*]?\s*/\s*\d{1,3}\.\d+(?![\d.])', line[code.end():]))
            or (_ONLY_AMOUNT_RE.search(line) and re.search(r'发行规模|票面利率|债券余额', line))
            or (timed_book and tenor_in_line and '/' in line)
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

    # 预处理阶段先分离尾部时间戳更新，避免其残留进 clean_work 污染前面的单斜杠尾量或 price_plan。
    timed_update = _parse_timed_quote_tail(core_seg)
    parse_seg = core_seg[:timed_update['start']].rstrip() if timed_update else core_seg

    # 提取期限、券码、券名
    tenor_m = TENOR_TOKEN_RE.search(parse_seg)
    tenor_raw = tenor_m.group(0).strip() if tenor_m else None

    code_m = BOND_CODE_FULL_RE.search(parse_seg)
    if not code_m and assume_market:
        code_m = re.search(r'(?<=\()\d{6,9}(?=\)\s*[,;:、]?\s*(?:卖出|买入))', parse_seg)
    if not code_m:
        code_m = re.search(r'(?<![0-9.])(\d{6,9})(?=\s+[\dA-Za-z\u4e00-\u9fff]{2,}|\s+--|\s+\d+\.\d+)', parse_seg)
    bond_code, market = (None, None)
    if code_m:
        bond_code, market = split_code_market(code_m.group(0))

    work, meta = _mask_quote_metadata(parse_seg)
    # 遮罩已识别的期限和券码
    if tenor_m:
        work = work.replace(tenor_m.group(0), ' ', 1)
    if code_m:
        work = work.replace(code_m.group(0), ' ', 1)

    # 提取债券简称（含可转债/科创债后缀括号如 25顺德农商二级资本债01(免)、26中建一局SCP001(科创债)、共建02优、GC厦轨01；剔除纯16进制哈希串）
    name_search = work
    for a, b, _ in reversed(_price_candidates(work)):
        name_search = name_search[:a] + ' ' * (b - a) + name_search[b:]
    bond_name = _quote_bond_name(name_search, parse_seg, code_m, assume_market=assume_market)
    if bond_name:
        work = work.replace(bond_name, ' ', 1)

    if not bond_code and not bond_name:
        return None, '\n'.join(trailing_utterances)

    # R5: 段内呼喊（如 S16 "私募 ofr 亳建~"）在段内吸收，不下放口语层
    work = re.sub(r'(?<![A-Za-z])(?:ofr|offer|bid)\s+[\u4e00-\u9fff]{2,6}\s*[*~～!！]+\s*$', ' ', work, flags=re.I)

    # R5: 检查单句内嵌尾部动作（如 S14 "... 【国利】 Ofr好到1.75行权，你Bid1.82行权" 或 S09 "这个看么"），剥离并下放给口语层
    inline_tail_m = re.search(
        r'((?:(?:Ofr|Bid)\s*(?:好到|退到|改到|给到|在)|(?:你们?|您)\s*(?:Bid|Ofr)|市场成交|这俩一家的|这个看[么吗?？]|这个还继续看)[^\n]*)$',
        parse_seg,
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
            # 只在一侧明确缺盘时，才把紧随价格对的独立数量分给有价侧；
            # 严禁把无单位裸小数（<15，如收益率 0.85/1.82）或右侧紧跟 ofr/bid 的 token 当作报量。
            pair = pair_slashes[used_price_idx]
            tail = clean_work[pair.end():].split()
            tail_tok = tail[0] if tail else ''
            bare_small_dec = False
            if tail_tok and '.' in tail_tok and '+' not in tail_tok and not re.search(unit_pat, tail_tok, re.I):
                try:
                    bare_small_dec = float(tail_tok.strip('*')) < 15.0
                except ValueError:
                    bare_small_dec = False
            followed_by_side = len(tail) >= 2 and bool(re.fullmatch(r'(?:ofr|offer|bid)\*?', tail[1], re.I))
            if (tail_tok and not bare_small_dec and not followed_by_side
                    and re.fullmatch(rf'(?:--\*?\+)?\d+(?:\.\d+)?{unit_pat}?\*?(?:\+\d+(?:\.\d+)?{unit_pat}?\*?)*', tail_tok, re.I)):
                if ofr_y is not None and pair[1].strip('*') in ('-', '--'):
                    ofr_vol, ofr_parts = parse_volume_expr(tail_tok)
                    if ofr_vol is not None:
                        single_tail_side = 'ofr'
                elif bid_y is not None and pair[2].strip('*') in ('-', '--'):
                    bid_vol, bid_parts = parse_volume_expr(tail_tok)
                    if bid_vol is not None:
                        single_tail_side = 'bid'

    # 模式C：单边行情（如 "1.72*出2200"、"--1.80请示"、"1.82 offer 1k"、"AAA 2000 1.44*"、"2.01行权 可以出2k"）
    if bid_y is None and ofr_y is None:
        # 「还能要 1000」「要 2000」：对手要买，记 bid 侧（FR-06.1）；「要吗/要不要/需要」不算方向词
        side_m = re.search(
            r'(?:(?<![A-Za-z])(ofr|offer|bid)(?![A-Za-z])|(双边))|(?<![发退需不想])(买入|卖出|出|卖|收|买|要)(?=\s*(?:\d|请示|$))',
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

    det = {}
    if price_plan:
        quote_side = 'bilateral' if len(price_plan) > 1 else next(iter(price_plan))
        side_source = 'structure' if quote_side == 'bilateral' else side_source or 'explicit'
        det = {side: (entry or _price_result('Z')) for side, (entry, _) in price_plan.items()}
        bid_y = det['bid']['value'] if det.get('bid', {}).get('kind') == 'Y' else None
        ofr_y = det['ofr']['value'] if det.get('ofr', {}).get('kind') == 'Y' else None
        if 'bid' in price_plan:
            bid_vol, bid_parts = price_plan['bid'][1]
        if 'ofr' in price_plan:
            ofr_vol, ofr_parts = price_plan['ofr'][1]

    # 行情快照后在时间戳右侧另附明确的单侧报价/方向，优先级高于 price_plan，只更新指定一侧。
    timed_applied = None
    if timed_update and (tenor_raw or meta['valuation_cnbd'] is not None or '/' in clean_work):
        timed_applied = timed_update
        new_side = timed_update['side']
        t_price = timed_update['price']
        t_vol = timed_update['vol']
        side_source = 'explicit'
        if timed_update.get('exercise_flag'):
            meta['exercise_flag'] = timed_update['exercise_flag']
        if t_price is not None:
            # 仅单侧标题下的空价占位才舍弃另一侧参考价。真实双边报价仍保留对侧。
            if inherited_side == new_side and assume_market and t_vol:
                if new_side == 'bid' and bid_y is None and ofr_vol is None:
                    ofr_y = None
                    det.pop('ofr', None)
                if new_side == 'ofr' and ofr_y is None and bid_vol is None:
                    bid_y = None
                    det.pop('bid', None)
            if new_side == 'bid':
                bid_y = t_price
                if t_vol:
                    bid_vol, bid_parts = parse_volume_expr(t_vol)
            else:
                ofr_y = t_price
                if t_vol:
                    ofr_vol, ofr_parts = parse_volume_expr(t_vol)
            if price_plan:
                det[new_side] = _price_result('Y', t_price)
        else:
            if t_vol:
                if new_side == 'bid':
                    bid_vol, bid_parts = parse_volume_expr(t_vol)
                else:
                    ofr_vol, ofr_parts = parse_volume_expr(t_vol)
            if price_plan and new_side not in det and (
                (new_side == 'bid' and bid_vol is not None) or (new_side == 'ofr' and ofr_vol is not None)
            ):
                det[new_side] = _price_result('Z')

    if side_source is None:
        side_source = 'structure' if (bid_y is not None or ofr_y is not None or '/' in clean_work) else 'default'
    if price_plan:
        quote_side = 'bilateral' if len(det) > 1 else (next(iter(det)) if det else (quote_side or 'bilateral'))
    elif bid_y is not None and ofr_y is not None:
        quote_side = 'bilateral'
    elif timed_applied and timed_applied['price'] is None:
        t_side = timed_applied['side']
        bid_has = bid_y is not None or bid_vol is not None or t_side == 'bid'
        ofr_has = ofr_y is not None or ofr_vol is not None or t_side == 'ofr'
        quote_side = 'bilateral' if (bid_has and ofr_has) else t_side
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
        quote['quote_side'] = quote_side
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
            r'(?:' + TENOR_TOKEN_RE.pattern + r'\s+\d{6,9}(?:\.[A-Za-z]{2})?\s+\S+|(?<![0-9A-Za-z.])' + BOND_YEAR_PAT + r'[\u4e00-\u9fff]{2,12}(?:MTN|PPN|SCP|Y|K|G)?\d{0,4}[A-Z]?(?=\s+\d+\.\d+))'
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
        u.strip() for u in (strip_broker_decor(x) for x in _consume_group_price_lines(quotes, extra_utterances)) if u.strip()
    ).strip()


# 机构类型口语：大行=工农中建交邮储；股份行=全国性股份制商业银行。只在同条批量报价内按券名筛选后回填价格。
BIG_BANK_NAME_KEYS = (
    '工商银行', '中国工商银行', '工商', '工行',
    '农业银行', '中国农业银行', '农业', '农行',
    '中国银行', '中行',
    '建设银行', '中国建设银行', '建设', '建行',
    '交通银行', '交行',
    '邮储银行', '邮储', '中国邮政储蓄银行', '中国邮政储蓄', '邮政储蓄银行', '邮政储蓄',
)

JOINT_STOCK_BANK_NAME_KEYS = (
    '招商银行', '招商', '招行', '浦发银行', '上海浦东发展银行', '浦东发展银行', '浦东发展', '浦发',
    '中信银行', '中信', '光大银行', '光大', '华夏银行', '华夏', '民生银行', '民生',
    '广发银行', '广发', '兴业银行', '兴业', '平安银行', '平安',
    '浙商银行', '浙商', '恒丰银行', '恒丰', '渤海银行', '渤海',
)

_NON_BANK_ISSUER_RE = re.compile(
    r'证券|基金|信托|理财|租赁|资管|保险|期货|金租|担保|控股|集团|城投|交投|建投|能投|产投|国投|水投|文旅|轨交|'
    r'电力|能源|华能|华电|国电|大唐|中电|三峡|石化|石油|中铁|中建|中交|中冶|中核|电网|高速|公路|铁路|航空|港口|'
    r'矿业|钢铁|煤炭|医药|地产|置业|财务|信达|华融|资产'
)

_POLICY_BANK_RE = re.compile(r'国开|国家开发|农发|农业发展|进出口|口行')

_BANK_PAPER_MARK = re.compile(r'银行|[工农中建交招]行|邮储|农商|农村商业|CD|存单|二级|TLAC', re.I)

_BANK_PERP_FIN_MARK = re.compile(r'永续|资本债|金融债', re.I)

_GROUP_BIG = re.compile(r'(?:国有)?大行|国有行|国大行|大型银行|[五六]大行')

_GROUP_JOINT = re.compile(r'股份(?:制)?(?:银行|行)?')

_GROUP_RURAL = re.compile(r'农商(?:行)?|农村商业银行')

_GROUP_CITY = re.compile(r'城商(?:行)?')

_GROUP_SIDE_PAT = r'(?:卖出|买入|出|收|卖|买|要|(?<![A-Za-z])(?i:ofr|offer|bid)(?![A-Za-z]))'

_GROUP_VOL_PAT = rf'(?:\d{{1,3}}(?:,\d{{3}})+(?:\.\d+)?|\d+(?:\.\d+)?\s*{_BOOK_UNIT}|[1-9]\d{{2,5}})(?![\d.%A-Za-z])'

_GROUP_UNIT_VOL_PAT = rf'\d+(?:\.\d+)?\s*{_BOOK_UNIT}(?![\d.%A-Za-z])'

_GROUP_PRICE_TOKEN = re.compile(
    r'(?P<grp>[\u4e00-\u9fff]{2,16}?)\s*(?:'
    rf'(?P<pre_side>{_GROUP_SIDE_PAT})\s*(?P<px_pre>\d+(?:\.\d+)?)(?:\s*%)?(?:\s+(?P<vol_pre>{_GROUP_VOL_PAT}))?'
    rf'|(?P<px>\d+(?:\.\d+)?)(?:\s*%)?(?:\s*(?P<post_side>{_GROUP_SIDE_PAT})(?:\s*(?P<vol_post>{_GROUP_VOL_PAT}))?|\s+(?P<vol_unit>{_GROUP_UNIT_VOL_PAT}))?'
    r')'
)

_BANK_SHORT_SYNONYMS = {
    '工商': ('工行',), '农业': ('农行',), '中国': ('中行',), '建设': ('建行',),
    '交通': ('交行',), '邮储': ('邮储',), '中国邮政储蓄': ('邮储',), '邮政储蓄': ('邮储',),
    '招商': ('招行',),
}


def _bank_issuer(name: str) -> str:
    core = re.sub(r'^\d{2}', '', str(name or ''))
    core = re.sub(r'(?:CD|存单|二级|永续|TLAC|资本债|金融债|债)[\s\S]*$', '', core, flags=re.I)
    return core.strip()


def _bank_core(name: str) -> str:
    iss = _bank_issuer(name)
    return re.sub(r'(?:银行|(?<=[\u4e00-\u9fff]{2})行)$', '', iss)


def _matches_bank_keys(name: str, keys: tuple[str, ...]) -> bool:
    iss = _bank_issuer(name)
    if not iss:
        return False
    core = _bank_core(name)
    if iss in keys or core in keys:
        return True
    if iss.startswith('中国') and iss not in ('中国银行', '中国邮政储蓄', '中国邮政储蓄银行'):
        trimmed = re.sub(r'(?:银行|(?<=[\u4e00-\u9fff]{2})行)$', '', iss[2:])
        if trimmed in keys or iss[2:] in keys:
            return True
    return False


def _is_commercial_bank_bond(name: str) -> bool:
    if not name or _NON_BANK_ISSUER_RE.search(name) or _POLICY_BANK_RE.search(name):
        return False
    if _BANK_PAPER_MARK.search(name):
        return True
    if _BANK_PERP_FIN_MARK.search(name):
        return _matches_bank_keys(name, BIG_BANK_NAME_KEYS) or _matches_bank_keys(name, JOINT_STOCK_BANK_NAME_KEYS)
    return False


def _group_targets(group: str, quotes: list[dict]) -> list[int]:
    """按机构类型或连写的发行人简称（如「江苏成都」）筛出同条批量报价中的对应券。"""
    names = [str(q.get('bond_name') or '') for q in quotes]
    banks = [i for i, n in enumerate(names) if _is_commercial_bank_bond(n)]
    big = {i for i in banks if _matches_bank_keys(names[i], BIG_BANK_NAME_KEYS)}
    joint = {i for i in banks if _matches_bank_keys(names[i], JOINT_STOCK_BANK_NAME_KEYS)} - big
    rural = {i for i in banks if re.search(r'农商|农村商业', names[i])}
    if _GROUP_BIG.fullmatch(group):
        return sorted(big)
    if _GROUP_JOINT.fullmatch(group):
        return sorted(joint)
    if _GROUP_RURAL.fullmatch(group):
        return sorted(rural)
    if _GROUP_CITY.fullmatch(group):
        return sorted(set(banks) - big - joint - rural)
    # 连写简称：用本条已出现的发行人核心名（含工行/交行等标准简称）按最长优先覆盖整个口语词，任何字无法归属就不筛选。
    core_to_indices: dict[str, set[int]] = {}
    for idx, n in enumerate(names):
        if not n:
            continue
        c = _bank_core(n)
        if len(c) >= 2:
            core_to_indices.setdefault(c, set()).add(idx)
            for syn in _BANK_SHORT_SYNONYMS.get(c, ()):
                core_to_indices.setdefault(syn, set()).add(idx)
    cores = sorted(core_to_indices, key=len, reverse=True)
    pos, picked = 0, set()
    while pos < len(group):
        hit = next((c for c in cores if group.startswith(c, pos)), None)
        if hit is None:
            return []
        picked.update(core_to_indices[hit])
        pos += len(hit)
        if group.startswith('银行', pos):
            pos += 2
        elif group.startswith('行', pos):
            pos += 1
    return sorted(picked)


def _quote_single_anchor(q: dict) -> float | None:
    """每只券去重提取唯一一个有效参考收益率（优先估值/盘口/锚点，不重复计 ofr_yield_pct 与 yield_pct）。"""
    for k in ('ofr_yield_pct', 'bid_yield_pct', 'yield_pct', 'valuation_cnbd', 'anchor_yield_pct'):
        v = q.get(k)
        if isinstance(v, (int, float)) and not isinstance(v, bool) and 0.3 <= float(v) <= 15.0:
            return float(v)
    return None


def _group_anchor(quotes: list[dict], targets: list[int]) -> float | None:
    target_vals = sorted(v for i in targets if (v := _quote_single_anchor(quotes[i])) is not None)
    if target_vals:
        return target_vals[len(target_vals) // 2]
    batch_vals = sorted(v for q in quotes if (v := _quote_single_anchor(q)) is not None)
    if batch_vals:
        return batch_vals[len(batch_vals) // 2]
    # 同批既无任何盘口价也无任何中债估值/锚点价时，仅对纯存单按 1.xx 常见价位谨慎兜底；其余品种缺锚点时不推断。
    if targets and all(re.search(r'CD|存单', str(quotes[i].get('bond_name') or ''), re.I) for i in targets):
        return 1.6
    return None


def _apply_group_price_line(quotes: list[dict], line: str) -> bool:
    """批量报价尾部「大行47 股份475出 江苏成都48出」：全覆盖扫描逐组筛选并原子校验冲突，任一异常则整句不处理。"""
    text = strip_broker_decor(line or '').strip()
    if not text or BOND_CODE_FULL_RE.search(text):
        return False
    matches = list(_GROUP_PRICE_TOKEN.finditer(text))
    if (not matches
            or not re.fullmatch(r'[\s，,；;、]*', text[:matches[0].start()])
            or any(not re.fullmatch(r'[\s，,；;、/]+', text[a.end():b.start()]) for a, b in zip(matches, matches[1:]))
            or not re.fullmatch(r'[\s，,；;、。!！~～]*', text[matches[-1].end():])):
        return False

    plan = []
    for m in matches:
        grp, px = m['grp'], m['px_pre'] or m['px']
        targets = _group_targets(grp, quotes) if (grp and px) else []
        if not targets:
            return False
        plan.append((grp, px, (m['pre_side'] or m['post_side'] or '').lower(), m['vol_pre'] or m['vol_post'] or m['vol_unit'], targets))

    resolved, seen_targets, seen_single = [], {}, {}
    for grp, px, side_tok, vol_tok, targets in plan:
        value = float(px) if '.' in px else resolve_shorthand_yield(px, _group_anchor(quotes, targets))
        if value is None or not 0.3 <= value <= 15.0:
            return False
        vol_val, vol_parts = parse_volume_expr(vol_tok) if vol_tok else (None, [])
        if vol_tok and (not vol_val or vol_val <= 0):
            return False
        want = 'ofr' if side_tok in ('出', '卖', '卖出', 'ofr', 'offer') else ('bid' if side_tok in ('收', '买', '买入', '要', 'bid') else None)
        per_target = []
        for i in targets:
            q = quotes[i]
            cur, is_def = q.get('quote_side'), q.get('side_source') == 'default'
            if cur == 'bilateral':
                if want is None and q.get('bid_yield_pct') is not None and q.get('ofr_yield_pct') is not None:
                    return False
                tside = want or 'ofr'
            elif cur in ('ofr', 'bid'):
                if want and want != cur and not is_def:
                    return False
                tside = want if (want and is_def) else cur
            else:
                tside = want or 'ofr'
            prev = seen_targets.get((i, tside))
            if prev and (abs(prev[0] - value) > 1e-9 or (prev[1] is not None and vol_val is not None and abs(prev[1] - vol_val) > 1e-9)):
                return False
            seen_targets[(i, tside)] = (value, vol_val if vol_val is not None else (prev[1] if prev else None))
            if cur != 'bilateral':
                if i in seen_single and seen_single[i] != tside:
                    return False
                seen_single[i] = tside
            per_target.append((i, tside))
        resolved.append((grp, px, want, vol_val, vol_parts, per_target))

    for grp, px, want, vol_val, vol_parts, per_target in resolved:
        for i, tside in per_target:
            q = quotes[i]
            cur, is_def = q.get('quote_side'), q.get('side_source') == 'default'
            val = seen_targets[(i, tside)][0]
            if cur != 'bilateral' and is_def and cur in ('ofr', 'bid') and tside != cur:
                if vol_val is None and q.get(tside + '_volume_wan') is None and q.get(cur + '_volume_wan') is not None:
                    q[tside + '_volume_wan'] = q[cur + '_volume_wan']
                    q[tside + '_volume_parts_wan'] = list(q.get(cur + '_volume_parts_wan') or [])
                q[cur + '_volume_wan'], q[cur + '_volume_parts_wan'], q[cur + '_yield_pct'] = None, [], None
            q['quote_side'] = 'bilateral' if cur == 'bilateral' else tside
            if cur != 'bilateral' and want:
                q['side_source'] = 'explicit'
            q[tside + '_yield_pct'] = val
            if vol_val is not None:
                q[tside + '_volume_wan'], q[tside + '_volume_parts_wan'] = vol_val, list(vol_parts)
            q['yield_pct'] = q['ofr_yield_pct'] if q.get('ofr_yield_pct') is not None else q.get('bid_yield_pct')
            q['volume_wan'] = q['ofr_volume_wan'] if q.get('ofr_volume_wan') is not None else q.get('bid_volume_wan')
            q['raw_price_token'] = f"{q['bid_yield_pct']}/{q['ofr_yield_pct']}" if (cur == 'bilateral' and q.get('bid_yield_pct') is not None and q.get('ofr_yield_pct') is not None) else px
            if q.get('market_prices'):
                if cur == 'bilateral':
                    q['market_prices'][tside] = _price_result('Y', val)
                else:
                    q['market_prices'] = {tside: _price_result('Y', val)}
                _put_market_prices(q, q['market_prices'])
            q['anchor_yield_pct'] = q.get('valuation_cnbd') or q.get('yield_pct') or val
            q.setdefault('tags', [])
            if 'group_price' not in q['tags']:
                q['tags'].append('group_price')
            q['group_price_label'] = grp
            q['evidence_text'] = (str(q.get('evidence_text') or '') + '\n' + text).strip()
    return True


def _consume_group_price_lines(quotes: list[dict], utterances: list[str]) -> list[str]:
    if len(quotes) < 2:
        return utterances
    return [u for u in utterances if not _apply_group_price_line(quotes, u)]
