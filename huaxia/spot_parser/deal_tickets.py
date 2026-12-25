"""现券经纪商成交回执与确认单解析（parse_deal_tickets）。"""
from __future__ import annotations

import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.identity import classify_institution_tier, is_own_trader_name, matches_own_org_alias
    from huaxia.amount_expression import AMOUNT_NUMBER_PATTERN, AMOUNT_UNIT_PATTERN, chinese_amount_view
    from huaxia.spot_parser.constants import (
        BOND_NAME_QUOTE_RE, SETTLEMENT_DATE_TOKEN_RE, SETTLEMENT_TOKEN_RE, TENOR_TOKEN_RE, _BOOK_UNIT,
        _LEADING_LEG_NO_RE, _SIDE_WORD_RE, _SPOT_MARKED_CASH_RE, _bond_name_matches, _extract_broker,
        norm_spot_text, split_code_market, strip_broker_decor, strip_placeholder_noise,
    )
    from huaxia.spot_parser.volumes_and_prices import (
        _clean_party_institution, _is_valid_deal_party_token, _match_tkn_gvn_parties,
        _our_institution_tier, _resolve_deal_counterparty, format_deal_price_display, parse_single_volume,
        parse_volume_expr,
    )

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
