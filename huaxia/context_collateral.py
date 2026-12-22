"""Evidence-bound collateral outputs; no external verification or trading I/O."""
import copy
import hashlib
import re
import unicodedata

CC_KINDS = ('COLLATERAL_REQUEST', 'COLLATERAL_RESULT', 'BOND_LIST')


def cc_parser(text, *, request_list=False):
    parser = globals().get('_CONTEXT_COLLATERAL_PARSE')
    if parser is None:
        from huaxia.collateral_rules import parse_collateral
        parser = parse_collateral
    return parser(text, contextual=True, request_list=request_list)


def cc_validator(items, message, evidence=None, *, observed=None):
    validate = globals().get('_CONTEXT_COLLATERAL_VALIDATE')
    if validate is None:
        from huaxia.guard import validate
    normalize_amount = globals().get('_CONTEXT_AMOUNT_TO_WAN')
    if normalize_amount is None:
        from huaxia.guard import amount_to_wan as normalize_amount
    if not isinstance(items, list) or any(not isinstance(i, dict) or i.get('kind') not in CC_KINDS for i in items):
        return None, ['COLLATERAL_ITEMS_INVALID']
    source = evidence if evidence is not None else message['raw_text']
    normalized = validate({'intents': list(dict.fromkeys(i['kind'] for i in items)), 'items': items},
                          message['message_id'], source, message['message_direction'], 'text')
    if normalized['processing_status'] != 'success':
        return None, normalized['issues']
    # 用原文中实际列出的券校验模型，不用模型自己的市场、折扣和结论互相佐证。
    if observed is None:
        parsed = cc_candidate({'raw_text': source})
        observed = [b for detail in (parsed or {}).get('items', []) for b in detail.get('bond_items', [])]
    for item in normalized['items']:
        for bond in item.get('bond_items', []):
            code = bond.get('bond_code')
            name = bond.get('bond_name_raw')
            lines = [line for line in re.split(r'[\n；;]', source) if
                     (re.search(r'(?<!\d)' + re.escape(code) + r'(?!\d)', line) if code else name and name in line)]
            if bond.get('evidence_text') and bond['evidence_text'] in [line.strip() for line in lines]:
                lines = [bond['evidence_text']]
            row = '\n'.join(lines)
            matches = [observed[i] for i in cc_positions(observed, bond)]
            if len(matches) > 1 and bond.get('evidence_text'):
                matches = [b for b in matches if b.get('evidence_text') == bond['evidence_text']]
            market = bond.get('market')
            if market and not any(b.get('market') == market for b in matches):
                if not code or not re.search(r'(?<!\d)' + re.escape(code + '.' + market) + r'(?![A-Za-z])', row, re.I):
                    return None, ['BOND_MARKET_CONFLICT']
            if bond.get('eligibility') is not None:
                if {b.get('eligibility') for b in matches} != {bond['eligibility']}:
                    return None, ['COLLATERAL_APPROVAL_WITHOUT_EVIDENCE']
            if bond.get('discount_ratio') is not None and not bond.get('discount_raw'):
                return None, ['COLLATERAL_DISCOUNT_WITHOUT_EVIDENCE']
            if bond.get('discount_raw') and bond['discount_raw'] not in row:
                return None, ['COLLATERAL_DISCOUNT_NOT_IN_BOND_ROW']
            if bond.get('discount_raw') and not any(b.get('discount_raw') == bond['discount_raw'] for b in matches):
                return None, ['COLLATERAL_DISCOUNT_WITHOUT_EVIDENCE']
            if bond.get('bond_name_raw') and bond['bond_name_raw'] not in row:
                return None, ['COLLATERAL_NAME_NOT_IN_BOND_ROW']
            numbers = row
            for value in (code, bond.get('bond_name_raw'), bond.get('discount_raw')):
                if value: numbers = numbers.replace(value, '')
            candidates = set()
            for match in re.finditer(r'\d+(?:\.\d+)?\s*(?:kw|k|w|e|亿元|万元|亿|万|元)?', numbers, re.I):
                candidates.add(normalize_amount(match[0]))
            for field in ('face_amount_wan','discounted_amount_wan','quantity'):
                values = set(candidates)
                label = {'face_amount_wan':r'券面金额|券面|面额|面值','discounted_amount_wan':r'折后金额','quantity':r'数量'}[field]
                unit = re.search(r'(?:'+label+r')\s*[（(]\s*(万元|亿元|元|万|亿)\s*[）)]', source)
                if unit:
                    for match in re.finditer(r'\d+(?:\.\d+)?',numbers): values.add(normalize_amount(match[0]+unit[1]))
                if bond.get(field) is not None and not any(abs(bond[field]-v)<1e-8 for v in values):
                    return None, ['COLLATERAL_NUMBER_NOT_IN_SOURCE:'+field]
    return normalized['items'], []


CC_UNRESOLVED = 'COLLATERAL_REPLY_TARGET_UNRESOLVED'
CC_AMBIGUOUS = 'COLLATERAL_BOND_AMBIGUOUS'
CC_CONFLICT = 'COLLATERAL_CONCLUSION_CONFLICT'
CC_FIELDS = ('borrower_account_raw', 'lender_account_raw', 'tenor')
CC_TOKEN = r'\d{6,12}(?:\.[A-Za-z]{2,4})?'
CC_REPLACE = re.compile(
    r'(?:换券\s*[:：]?\s*)?(?:将|把)?\s*(' + CC_TOKEN + r')\s*(?:换成|换为|换|替换为|改成|改为)\s*('
    + CC_TOKEN + r')[。！!]?')
CC_ADD = re.compile(r'(?:补券|追加押券|补充押券|补充券|加券)\s*[:：]?\s*(.+)', re.S)
CC_CORRECT = re.compile(r'更正|纠正|修正|说错|写错|改为|改成|改判|以.{0,16}为准')
CC_FUNDING = re.compile(r'(?:借|出|融入|融出|回购)\s*(?:资金|隔夜|\d)|发单|融资(?!租赁|担保)|利率\s*[:：]?\s*\d|报价')
# 券表行：券码后接空白/逗号/竖线/制表符分隔的券名或结论，或独立券名（年份+简称+MTN/债/CP/PPN 等后缀）。
# 券名中的“融资”、票面利率列和通过/不通过结论都不是资金指令。
CC_BOND_NAME = (r'(?<![\d.])\d{2}(?:(?![亿万元天个月日号笔点年倍])[\u4e00-\u9fff]){2,12}?'
                r'(?:MTN|SCP|CP|PPN|ABN|ABS|CD|债|\d{2,4})[A-Z0-9]{0,4}(?![\d.%])')
CC_BOND_ROW = re.compile(
    r'(?<!\d)\d{6,12}(?:\.(?:IB|SH|SZ|BJ)(?![A-Za-z])|(?=[ \t]*[,，|\t][ \t]*[^\s,，|]*[\u4e00-\u9fffA-Za-z])'
    r'|(?=\s+[^\s]*[\u4e00-\u9fff]))|' + CC_BOND_NAME, re.I)
CC_WITHDRAW_MARKER = re.compile(r'^\s*\[withdraw msg\]', re.I)
CC_BATCH = r'(?:(?:这|该|本|上)(?:一)?批(?:次)?(?:的)?(?:[对验兑送]券|券单|券清单)?|(?:这|该|本)?(?:[对验兑送]券|券单|券清单)(?:请求|申请|批次)?)'
CC_WITHDRAW = re.compile(r'(?:请|麻烦|帮我|我)?\s*(?:(?:撤回|撤销|取消|作废)\s*' + CC_BATCH +
                         r'|' + CC_BATCH + r'\s*(?:撤回|撤销|取消|作废))(?:了)?[。!！]?')


def cc_text(text):
    strip_broker = globals().get('cg_strip_broker')
    if strip_broker is None:
        from huaxia.context_guards import cg_strip_broker as strip_broker
    return strip_broker(re.sub(r'\[/pic/[^\]]+\]', '', text)).strip()


def cc_reference(message):
    reference = globals().get('am_reference')
    if reference is None:
        from huaxia.context_amendments import am_reference as reference
    return reference(message)


def cc_previous_id(state, mid):
    seen = state.get('seen_message_ids') or []
    if seen and seen[-1] == mid:
        return seen[-2] if len(seen) > 1 else None
    return seen[-1] if seen else None


def cc_funding_issue(state, message):
    """涉及在谈询价的送券动作先按资金规则核对引用、账户、期限和档位。"""
    if not state or not state.get('inquiries') or not re.search(r'[验兑对]券', message.get('raw_text') or ''):
        return None
    check = globals().get('am_instruction_issue')
    engine = globals()
    if check is None:
        from huaxia import context_engine
        from huaxia.context_amendments import am_instruction_issue as check
        engine = vars(context_engine)
    return check(message, state, engine)


_CC_INLINE_SHEET = re.compile(
    r'^((?:(?:请|麻烦|辛苦|帮忙|帮我|帮看|帮|再|重新|一批|新一批)[ \t]*){0,4}'
    r'(?:核?对|验|兑|看)(?:一下|一批|一波|下)?券(结果|反馈|回复|回执)?)'
    r'(?:[ \t]*[:：][ \t]*|[ \t]+)(?=\d)')


def _cc_inline_sheet(text):
    """标题和首券同行时仍按原有逐行规则校验。仅在解析副本中把标题单列。"""
    heading = _CC_INLINE_SHEET.match(text)
    if not heading:
        return None
    body = text[heading.end():]
    rows = [s.strip() for s in re.split(r'[\n;；]', body) if s.strip()]
    candidate = cc_parser(heading[1] + '\n' + body)
    if (not candidate or candidate.get('tables') or candidate.get('issues')
            or len(candidate.get('items') or []) != 1):
        return None
    item = candidate['items'][0]
    bonds = item.get('bond_items') or []
    if not bonds or len(rows) != len(bonds):
        return None
    report = item.get('kind') == 'COLLATERAL_RESULT'
    if not report and (heading[2] or item.get('kind') != 'COLLATERAL_REQUEST'
                       or item.get('request_kind') != 'request'):
        return None
    for row, bond in zip(rows, bonds):
        code = bond.get('bond_code')
        name = bond.get('bond_name_raw')
        if report and not bond.get('eligibility'):
            return None
        if not code and not (report and name and re.search(r'[\u4e00-\u9fff]', name)):
            return None
        if code and not bond.get('market'):
            # 无市场的日期、手机号均不能充当券码。纯代码请求每行只认一个标的。
            if re.fullmatch(r'(?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])|1[3-9]\d{9}', code):
                return None
            if not report and not name and row.strip(' 。！!') != code:
                return None
    return candidate


def _cc_inline_named_request(text):
    """明确送券指令后，逐段核对同一行的券码和简称。简称可以没有发行年份。"""
    header = re.match(r'^[^\d，,。；;?!？！\n]{0,20}?(?:核?对|验|兑|看)(?:一下|下|一批|一波)?券\s*[:：]?\s*(?=\d)', text)
    if not header or re.search(r'如果|假如|要是|暂|不用|不必|不要|取消|撤销|撤回|明天|后天|稍后|历史|'
                               r'结果|完成|已|通过|汇总|通知|询价|报价|借|回购|交易|利率|折扣', header[0]):
        return None
    classify = globals().get('_request_kind')
    if classify is None:
        from huaxia.collateral_rules import _request_kind as classify
    if classify(text) != 'request':
        return None
    rows = re.split(r'[，,、;；\n]', text[header.end():].strip(' 。!！'))
    if len(rows) < 2:
        return None
    bonds = []
    for row in rows:
        row = row.strip()
        pair = re.fullmatch(r'(\d{6,12})(?:\.([A-Za-z]{2,4}))?[ \t]+([\w（）()—－-]{2,64})', row)
        if not pair or not re.search(r'[\u4e00-\u9fff]', pair[3]):
            return None
        if re.search(r'可押|质押|通过|合格|审批|折扣|折算|待核|[验对兑]券|不可|不行|没过|[?？]|'
                     r'面值|金额|[0-9](?:万|亿|元)|\d{6,12}', pair[3]):
            return None
        bond = {'bond_code': pair[1], 'bond_name_raw': pair[3], 'evidence_text': row}
        if pair[2]:
            bond['market'] = pair[2].upper()
        bonds.append(bond)
    return {'intents': ['COLLATERAL_REQUEST'], 'items': [
        {'kind': 'COLLATERAL_REQUEST', 'request_kind': 'request', 'bond_items': bonds, 'evidence_text': text}]}


_CC_COMPACT_RESULT = re.compile(
    r'(\d{6,12})(?:\.([A-Za-z]{2,4}))?[ \t]+(\d+(?:\.\d+)?(?:%|％|折))'
    r'(通过|合格|可押|可质押|可以押|不通过|未通过|不合格|不可押|不能押|不可质押)'
    r'(?:[，,]\s*(?:折扣[价率]?|折算率|质押率)\s*[:：]?\s*(\d+(?:\.\d+)?[%％折]?))?'
)


def _cc_compact_result(text):
    """只拆分明确券码后的连写折扣和判词，不把折扣当成带年份的券名。"""
    rows = [row.strip() for row in re.split(r'[;；\n]', text.strip(' 。!！')) if row.strip()]
    matches = [_CC_COMPACT_RESULT.fullmatch(row) for row in rows]
    if not matches or not all(matches):
        return None
    ratio = globals().get('discount_to_ratio')
    if ratio is None:
        from huaxia.guard import discount_to_ratio as ratio
    bonds = []
    seen = {}
    for row, match in zip(rows, matches):
        code, market, discount, verdict, repeated = match.groups()
        try:
            value = ratio(discount)
            if repeated and ratio(repeated) != value:
                return {'items': [], 'intents': [], 'issues': ['DISCOUNT_CONFLICT']}
        except ValueError:
            return {'items': [], 'intents': [], 'issues': ['DISCOUNT_FORMAT_INVALID']}
        outcome = '通过' if verdict in ('通过', '合格', '可押', '可质押', '可以押') else '不通过'
        signature = ((market or '').upper(), value, outcome)
        if code in seen:
            if seen[code] != signature:
                return {'items': [], 'intents': [], 'issues': [CC_CONFLICT]}
            continue
        seen[code] = signature
        bond = dict(bond_code=code, discount_raw=discount, discount_ratio=value,
                    eligibility=outcome, evidence_text=row)
        if market:
            bond['market'] = market.upper()
        bonds.append(bond)
    return {'items': [dict(kind='COLLATERAL_RESULT', bond_items=bonds, evidence_text=text)],
            'intents': ['COLLATERAL_RESULT'], 'requires_prior_request': True}


def cc_candidate(message, state=None):
    """保留原文，只在工作副本中分离融资子句、券单操作和券表。"""
    text = cc_text(message['raw_text'])
    if not text:
        return None
    if CC_WITHDRAW_MARKER.match(text) or CC_WITHDRAW.fullmatch(text):
        return {'intents': [], 'items': [], 'operation': 'withdraw'}
    # 券表行内的发行人名、票面利率不是资金指令。只移除独立的资金子句。
    parts = re.split(r'[\n；;。]', text)
    kept = [p for p in parts if not CC_FUNDING.search(p) or CC_BOND_ROW.search(p)]
    mixed = len(kept) != len(parts)
    if mixed:
        text = '\n'.join(kept).strip()
        if not re.search(r'[对验兑看]券|(?:债券|证券)代码|券码|\d{6,12}\.[A-Za-z]{2,4}', text):
            return None
    replace, add = CC_REPLACE.fullmatch(text), CC_ADD.fullmatch(text)
    operation = None
    if replace:
        operation = 'replace'
        text = '\n'.join(replace.groups())
    elif add:
        operation = 'add'
        text = add[1]
    if re.fullmatch(r'\d{6,12}', text):
        item = {'kind': 'BOND_LIST', 'bond_items': [{'bond_code': text, 'evidence_text': text}]}
        if not operation:
            if not state or not state.get('collateral_records'):
                return None
            previous = cc_previous_id(state, message.get('message_id'))
            parent, errors = cc_select_parent(state['collateral_records'], message, item, previous_id=previous, state=state)
            if not parent or errors:
                return None
        candidate = {'intents': ['BOND_LIST'], 'items': [item]}
    else:
        candidate = _cc_compact_result(text) if not mixed and not operation else None
        if candidate is None:
            candidate = cc_parser(text)
        if not candidate and not operation and not mixed:
            candidate = _cc_inline_sheet(text) or _cc_inline_named_request(text)
        # 同一人分两次发送请求和名单时，也不能把没有单位的数值解释成折扣或面额。
        records = (state or {}).get('collateral_records', [])
        if (candidate and not operation and len(candidate.get('items', [])) == 1
                and any(r.get('kind') == 'COLLATERAL_REQUEST' and not r.get('bond_items') for r in records)):
            detail = candidate['items'][0]
            if detail.get('bond_items') and detail.get('kind') != 'COLLATERAL_REQUEST':
                pending, _ = cc_select_parent(records, message, dict(detail, kind='BOND_LIST'), state=state,
                                              previous_id=cc_previous_id(state, message.get('message_id')))
                if pending:
                    candidate = cc_parser(text, request_list=True)
    if not candidate or candidate.get('short_scope') or not set(candidate.get('intents', [])) <= set(CC_KINDS):
        return None
    if 'COLLATERAL_REQUEST' in candidate.get('intents', []) and cc_funding_issue(state, message):
        return None
    if mixed:
        candidate['mixed'] = True
    if operation:
        candidate['operation'] = operation
    for item in candidate['items']:
        item['evidence_text'] = message['raw_text']
    return candidate


def cc_checked_document(candidate, message):
    """整表先做一次校验。遇到证据冲突时只隔离出错的行，保留其余表和原行号。"""
    problems = list(candidate.get('issues', []))
    if not candidate['items']:
        return [], problems
    items, errors = cc_validator(candidate['items'], message)
    tables = candidate.get('tables')
    if not tables:
        return items, problems + errors
    if not errors:
        for item, table in zip(items, tables):
            if table:
                item['table'] = table
        return items, problems
    observed = [b for detail in (cc_candidate(message) or {}).get('items', []) for b in detail.get('bond_items', [])]
    items = []
    for raw, table in zip(candidate['items'], tables):
        if not table:
            checked, errors = cc_validator([raw], message, observed=observed)
            items.extend(checked or [])
            problems.extend(errors)
            continue
        detail = None
        meta = dict(table, row_numbers=[], issues=list(table.get('issues', [])))
        for bond, number in zip(raw['bond_items'], table['row_numbers']):
            checked, errors = cc_validator([dict(raw, bond_items=[bond])], message, observed=observed)
            if errors:
                issue = 'COLLATERAL_ROW_UNRESOLVED:' + str(number)
                meta['issues'].append(issue)
                problems.append(issue)
            else:
                meta['row_numbers'].append(number)
                if detail is None:
                    detail = dict(checked[0], table=meta)
                    items.append(detail)
                else:
                    detail['bond_items'].extend(checked[0]['bond_items'])
    return items, problems


def cc_same_peer(record, message):
    if message.get('conversation_type') != 'group' or message.get('message_direction') == 'sent':
        return True
    return record.get('counterparty_sender_id') in (None, message.get('sender_id'))


def cc_live_source(record, message, ref):
    """短期消息窗口外，只能从有效券单的明确来源恢复同一会话的引用。"""
    if (not record.get('record_id') or record.get('diagnostic_only') or record.get('kind') not in CC_KINDS
            or record.get('request_kind', 'request') != 'request'
            or record.get('status') in ('cancelled', 'withdrawn') or record.get('source_text_complete') is False
            or any(record.get(k) and record[k] != message.get(k) for k in ('source_account_id', 'conversation_id'))):
        return False
    sender, direction = message.get('sender_id'), message.get('message_direction')
    if not sender or not direction:
        return False
    if record.get('result_direction'):
        return record['result_direction'] == direction and record.get('result_sender_id') == sender
    if CC_WITHDRAW_MARKER.match(message.get('raw_text', '')) or CC_WITHDRAW.fullmatch(message.get('raw_text', '')):
        return cc_can_withdraw(record, message, ref)
    if direction == record.get('request_direction'):
        return record.get('request_sender_id') == sender
    return direction == 'sent' or record.get('counterparty_sender_id') in (None, sender)


def cc_identity(bond):
    code = str(bond.get('bond_code') or '').strip().upper()
    market = str(bond.get('market') or '').strip().upper().lstrip('.')
    if '.' in code:
        code, suffix = code.rsplit('.', 1)
        market = suffix if not market or suffix == market else 'CONFLICT'
    name = unicodedata.normalize('NFKC', str(bond.get('bond_name_raw') or '')).upper()
    return code, market, re.sub(r'\s+', '', name)


def _cc_verified_code(bond, state):
    """只接受当前会话留存的唯一已核实债券，裸码跨市场或同名多券均不补。"""
    known = ((state or {}).get('resolved_entities') or {}).get('bonds') or {}
    if not isinstance(known, dict) or not known:
        return None
    matches = globals().get('bond_hit_matches')
    if matches is None:
        from huaxia.bond_identity import bond_hit_matches as matches
    code, market, name = cc_identity(bond)
    hits = [hit for hit in known.values() if isinstance(hit, dict) and hit.get('entity_type') == 'bond'
            and hit.get('entity_id') and hit.get('code') and not hit.get('review_required')
            and hit.get('match_status') != 'ambiguous' and matches(hit, code, market, name)]
    if len(hits) != 1:
        return None
    return cc_identity({'bond_code': hits[0]['code']})[:2]


def _cc_link_named_verdicts(item, records, state):
    """先由名称和原申请的代码各自查证，再由原有选单逻辑核对来源与双方。"""
    rows = item.get('bond_items') or []
    if not any(b.get('bond_name_raw') and not b.get('bond_code') for b in rows):
        return item
    requested = {_cc_verified_code(b, state) for record in records if record.get('request_message_ids')
                 and record.get('status') not in ('cancelled', 'withdrawn')
                 for b in record.get('bond_items') or [] if b.get('bond_code') and not b.get('bond_name_raw')}
    requested.discard(None)
    if not requested:
        return item
    linked = []
    for row in rows:
        if row.get('bond_name_raw') and not row.get('bond_code'):
            key = _cc_verified_code(row, state)
            if key in requested:
                row = dict(row, bond_code=key[0], market=key[1] or None)
        linked.append(row)
    return dict(item, bond_items=linked)


def cc_positions(bonds, target):
    """只按原单的显式身份定位。重复持仓还需分行依据。"""
    code, market, name = cc_identity(target)
    positions = []
    for index, old in enumerate(bonds):
        old_code, old_market, old_name = cc_identity(old)
        if not ((code and old_code == code) or (name and old_name == name)):
            continue
        if (code and old_code and code != old_code or name and old_name and name != old_name
                or market and old_market and market != old_market or 'CONFLICT' in (market, old_market)):
            continue
        positions.append(index)
    if len(positions) > 1:
        for key in ('face_amount_wan', 'quantity', 'quantity_unit'):
            if target.get(key) is not None:
                positions = [i for i in positions if bonds[i].get(key) == target[key]]
    elif positions:
        old = bonds[positions[0]]
        if any(old.get(k) is not None and target.get(k) is not None and old[k] != target[k]
               for k in ('face_amount_wan', 'quantity', 'quantity_unit')):
            return []
    return positions


def cc_inquiry_anchor(state, message, item, ref):
    """送券和答复都明确引用同一资金消息时，核验其唯一、有效的询价归属。"""
    if not state or not ref:
        return None
    source = (state.get('sources') or {}).get(ref)
    if (not source or source.get('source_text_complete') is False or source.get('privacy_filtered')
            or any(source.get(k) != message.get(k) for k in ('source_account_id', 'conversation_id'))):
        return None
    links = (state.get('message_quote_links') or {}).get(ref, [])
    matches = []
    for inquiry in state.get('inquiries') or []:
        iid, qid = inquiry.get('inquiry_id'), inquiry.get('business_quote_id')
        business = (state.get('business_quotes') or {}).get(qid) or {}
        if (not iid or inquiry.get('status') in ('cancelled', 'withdrawn')
                or iid in (state.get('blocked_inquiries') or {})
                or business.get('active') is False or business.get('review_status') == 'needs_clarification'
                or (ref not in (inquiry.get('created_message_id'), inquiry.get('updated_message_id'))
                    and qid not in links)):
            continue
        if (message.get('conversation_type') == 'group' and message.get('message_direction') == 'received'
                and inquiry.get('counterparty_sender_id') != message.get('sender_id')):
            continue
        fields = inquiry.get('fields') or {}
        borrower, lender = item.get('borrower_account_raw'), item.get('lender_account_raw')
        mine, peer = (lender, borrower) if fields.get('funding_direction') == '出' else (borrower, lender)
        if any(a and b and a != b for a, b in ((mine, fields.get('our_account_raw')),
                (peer, fields.get('counterparty_account_raw')), (item.get('tenor'), fields.get('tenor')))):
            continue
        matches.append(iid)
    return matches[0] if len(matches) == 1 else None


def cc_select_parent(records, message, item, *, previous_id=None, state=None):
    """直接回复、短答和主数据补齐共用同一入口。无命中和有冲突分开返回。"""
    ref, supplied, error = cc_reference(message)
    if error:
        return None, [CC_UNRESOLVED, error]
    if supplied and not ref:
        return None, [CC_UNRESOLVED]
    if item.get('kind') == 'COLLATERAL_REQUEST':
        issue = cc_funding_issue(state, message)
        if issue:
            return None, [CC_UNRESOLVED, issue]
    rows = item.get('bond_items') or []
    operation = item.get('operation')
    reply = item.get('kind') == 'COLLATERAL_RESULT'
    short = item.get('short_scope')
    scope = [r for r in records if r.get('record_id') and not r.get('diagnostic_only')
             and r.get('request_kind', 'request') == 'request'
             and all(not r.get(k) or r[k] == message.get(k) for k in ('source_account_id', 'conversation_id'))]
    closed = [r for r in scope if r.get('status') in ('cancelled', 'withdrawn')]
    if supplied and any(ref in (r.get('source_message_ids') or []) for r in closed):
        return None, [CC_UNRESOLVED]
    scope = [r for r in scope if r.get('status') not in ('cancelled', 'withdrawn')]
    if supplied:
        direct = [r for r in scope if ref in (r.get('source_message_ids') or [])]
        if direct:
            scope = direct
        else:
            iid = cc_inquiry_anchor(state, message, item, ref)
            if not iid:
                return None, [CC_UNRESOLVED]
            linked = [r for r in scope if r.get('inquiry_id') == iid]
            if not linked and not operation and not short:
                # 可以先收到明确逐券的独立结果。若同一标的已在其他单上，不能改挂询价。
                if not reply or not any(cc_positions(r.get('bond_items', []), b) for r in scope for b in rows):
                    return None, []
            scope = linked
    if not reply and not operation:
        # 先发清单与先发空请求对称处理。两张独立请求不能靠“最近一张”消歧。
        if item.get('kind') == 'COLLATERAL_REQUEST' and rows:
            return None, []
        wanted = 'COLLATERAL_REQUEST' if rows else 'BOND_LIST'
        scope = [r for r in scope if r.get('kind') == wanted and bool(r.get('bond_items')) != bool(rows)]
    candidates, conflict, reported, ambiguous, participant = [], False, False, False, False
    for record in scope:
        old = record.get('bond_items') or []
        direction = record.get('request_direction')
        if (reply and not short) or operation == 'replace':
            expected = rows[:1] if operation == 'replace' else rows
            matches = [cc_positions(old, b) for b in expected]
            if any(len(hits) != 1 for hits in matches):
                if ((all(matches) or (item.get('table') and any(matches))) and cc_same_peer(record, message)
                        and not any(record.get(k) and item.get(k) and record[k] != item[k] for k in CC_FIELDS)):
                    ambiguous = True
                old_ids = [cc_identity(b) for b in old]
                if any((code and code == c) or (name and name == n)
                       for code, _, name in map(cc_identity, expected) for c, _, n in old_ids):
                    conflict = True
                continue
        if any(record.get(k) and item.get(k) and record[k] != item[k] for k in CC_FIELDS):
            conflict = True
            continue
        if not cc_same_peer(record, message):
            participant = True
            continue
        if reply:
            if record.get('kind') == 'COLLATERAL_RESULT' and not direction:
                # 没有先行送券的逐券结果，只能由原报告人接续。引用只定位，不能替代身份。
                if (not record.get('result_sender_id') or record['result_sender_id'] != message.get('sender_id')
                        or not record.get('result_direction') or record['result_direction'] != message.get('message_direction')):
                    participant = True
                    continue
            if short and short != 'discount' and not supplied and record.get('reply_complete'):
                continue
            if direction and direction == message.get('message_direction'):
                reported = (short == 'all' and message.get('conversation_type') != 'group' and len(scope) == 1
                            and old and not any(b.get('eligibility') for b in old)
                            and record.get('source_text_complete') is not False and not record.get('issues'))
                participant = True
                continue
            if (message.get('conversation_type') == 'group' and message.get('message_direction') == 'received'
                    and not record.get('counterparty_sender_id') and (short or not supplied)):
                participant = True
                continue
        elif (direction and direction != message.get('message_direction')
              or record.get('request_sender_id') and record['request_sender_id'] != message.get('sender_id')):
            continue
        candidates.append(record)
    if ambiguous:
        return None, [CC_UNRESOLVED, CC_AMBIGUOUS]
    if len(candidates) == 1:
        target = candidates[0]
        if not reply and not operation and not supplied and target.get('source_message_id') != previous_id:
            return None, []
        if target.get('source_text_complete') is False:
            return None, [CC_UNRESOLVED, 'SOURCE_TEXT_INCOMPLETE']
        if short and (not target.get('bond_items') or target.get('issues')):
            return None, [CC_UNRESOLVED]
        return target, []
    if reported:
        return None, [CC_UNRESOLVED, 'COLLATERAL_SAME_SIDE_REVIEW']
    if reply and not candidates and any(cc_positions(r.get('bond_items', []), b) for r in closed for b in rows):
        return None, [CC_UNRESOLVED]
    if len(candidates) > 1 or supplied or short or operation or (reply and (conflict or participant)):
        return None, [CC_UNRESOLVED] + ([CC_AMBIGUOUS] if conflict else [])
    return None, []


def cc_short_reply(message, state):
    text = cc_text(message['raw_text'])
    match = re.fullmatch(
        r'((?:这些|这批|上述|券|剩下|剩余|余下|其余|其他|其它)(?:的)?(?:券|债券)?|)(都|全部|均|全)?'
        r'(通过|已通过|肯定通过|明确通过|过了|合格|可质押|可押|可以押|没过|未通过|不能通过|不予通过|'
        r'无法通过|未能通过|未予通过|不通过|不合格|不可质押|不可押|不可以押|不能押)(?:了)?[。！!~～]?',
        text)
    if match:
        scope = ('remaining' if re.match(r'剩|余下|其余|其他|其它', match[1]) else
                 'all' if match[2] or match[1] not in ('', '券') else 'one')
        changes = {'eligibility': '不通过' if match[3].startswith(('不', '没', '未', '无法')) else '通过'}
    else:
        parsed = cc_parser(text) if re.match(r'折扣|折算率|质押率', text) else None
        if not parsed or parsed.get('short_scope') != 'discount':
            return None
        scope, changes = 'discount', parsed['items'][0]['bond_items'][0]
    item = {'kind': 'COLLATERAL_RESULT', 'evidence_text': text, 'bond_items': [], 'short_scope': scope}
    parent, errors = cc_select_parent(state.get('collateral_records', []), message, item, state=state)
    if 'COLLATERAL_SAME_SIDE_REVIEW' in errors:
        item['reported_eligibility'] = changes['eligibility']
    if parent:
        rows = parent['bond_items']
        if scope == 'remaining':
            rows = [b for b in rows if not b.get('eligibility')]
        # 未指明标的的统答不能替只有裸码、且尚无唯一主数据的申请作肯定确认。
        if (changes.get('eligibility') == '通过' and not cc_reference(message)[1]
                and any(b.get('bond_code') and not b.get('market') and not b.get('bond_name_raw')
                        and not _cc_verified_code(b, state) for b in rows)):
            return {'items': [item], 'issues': [CC_UNRESOLVED]}
        if rows and (scope in ('all', 'remaining') or len(rows) == 1):
            item['bond_items'] = [dict(copy.deepcopy(b), **changes) for b in rows]
            item['parent_id'] = parent['record_id']
            return {'items': [item], 'parent_id': parent['record_id'], 'issues': [],
                    'source_ids': parent.get('source_message_ids', []), 'complete': True}
    return {'items': [item], 'issues': errors or [CC_UNRESOLVED]}


def cc_merge_updates(previous, incoming, *, correct=False):
    result, selected, errors = copy.deepcopy(previous), {}, []
    for row in incoming:
        positions = cc_positions(previous, row)
        if len(positions) != 1:
            return copy.deepcopy(previous), [], [CC_AMBIGUOUS]
        index = positions[0]
        prior = selected.setdefault(index, {})
        changed = {k: v for k, v in row.items() if v is not None and v != ''}
        if any(prior.get(k) is not None and changed.get(k) is not None and prior[k] != changed[k]
               for k in ('eligibility', 'discount_ratio', 'face_amount_wan', 'quantity')):
            errors.append(CC_CONFLICT)
            continue
        if (not correct and previous[index].get('eligibility') and changed.get('eligibility')
                and previous[index]['eligibility'] != changed['eligibility']):
            errors.append(CC_CONFLICT)
            continue
        prior.update(changed)
    if errors:
        return copy.deepcopy(previous), [], list(dict.fromkeys(errors))
    for index, changes in selected.items():
        if (changes.get('eligibility') == '不通过' and previous[index].get('eligibility') == '通过'
                and changes.get('discount_ratio') is None):
            result[index].update(discount_raw=None, discount_ratio=None, discounted_amount_wan=None)
        result[index].update(changes)
    return result, list(selected), []


def cc_merge_bonds(previous, incoming):
    return cc_merge_updates(previous, incoming)[0]


def cc_report_columns(item):
    """无标题四列只认原行的完整身份、数字折扣及明确结论，不从原单借字段。"""
    source = item.get('evidence_text') or ''
    lines = [(n, line.strip()) for n, line in enumerate(source.splitlines(), 1) if line.strip()]
    rows = item.get('bond_items') or []
    if not rows or len(lines) != len(rows):
        return {}
    seen = set()
    for (_, line), row in zip(lines, rows):
        cells = re.split(r'[\s,，|]+', line.strip('|'))
        code, market, name = cc_identity(row)
        if (len(cells) != 4 or not code or not market or not name or (code, market) in seen
                or cells[0].upper() != code + '.' + market or cells[1] != row.get('bond_name_raw')
                or cells[2] != row.get('discount_raw') or not re.fullmatch(r'\d+(?:\.\d+)?(?:[%％折])?', cells[2])
                or row.get('discount_ratio') is None):
            return {}
        parsed = cc_parser(line)
        observed = [b for i in (parsed or {}).get('items', []) for b in i.get('bond_items', [])]
        if len(observed) != 1 or any(observed[0].get(k) != row.get(k) for k in ('eligibility', 'discount_ratio')):
            return {}
        seen.add((code, market))
    return {'header': None, 'headerless': True, 'status_column': True,
            'row_numbers': [n for n, _ in lines], 'issues': []}


def cc_review(item, errors):
    """只展示本轮明示身份和风险，未定位的结论不进入整单。"""
    errors = list(dict.fromkeys(errors))
    rows = [] if item.get('short_scope') else [
        {k: row[k] for k in ('bond_code', 'market', 'bond_name_raw', 'evidence_text') if row.get(k)}
        for row in item.get('bond_items') or []]
    current = {'kind': item['kind'], 'evidence_text': item.get('evidence_text'), 'bond_items': rows,
               'extraction_status': 'needs_review', 'issues': errors}
    table = item.get('table') or {}
    if not table and item.get('kind') == 'COLLATERAL_RESULT' and CC_UNRESOLVED in errors and rows:
        table = cc_report_columns(item)
    # 归属不明不抹去明确表格里的本轮事实。报告字段不参与原单合并和验券报文。
    if (CC_UNRESOLVED in errors and (table.get('header') or table.get('headerless')) and table.get('status_column')
            and not table.get('issues') and rows and len(rows) == len(table.get('row_numbers', []))
            and not {CC_CONFLICT, 'SOURCE_TEXT_INCOMPLETE', 'IMAGE_ORIGINAL_MISSING'}.intersection(errors)
            and all(row.get('eligibility') in ('通过', '不通过') for row in item['bond_items'])):
        current['table'] = copy.deepcopy(table)
        current.update({k: item[k] for k in CC_FIELDS if item.get(k)})
        for visible, row in zip(rows, item['bond_items']):
            for key in ('eligibility', 'discount_raw', 'discount_ratio'):
                visible['reported_' + key] = row.get(key)
    if item.get('reported_eligibility'):
        current['reported_eligibility'] = item['reported_eligibility']
    return None, current, errors


def cc_business_values(rows):
    return [{k: v for k, v in row.items() if v is not None and k not in ('discount_raw', 'evidence_text')}
            for row in rows]


def cc_apply_item(records, message, item, *, issues=(), previous_id=None, index=0, state=None,
                  requires_prior_request=False):
    """在副本完成全部检查后一次写回。返回整单、本轮点名的券和本轮风险。"""
    mid = message['message_id']
    warnings = list(issues)
    if message.get('source_text_complete') is False:
        warnings.append('SOURCE_TEXT_INCOMPLETE')
    if item.get('request_kind', 'request') != 'request':
        return None, None, warnings
    reply = item.get('kind') == 'COLLATERAL_RESULT'
    if reply and not item.get('short_scope'):
        item = _cc_link_named_verdicts(item, records, state)
    incoming = item.get('bond_items') or []
    if reply and not any(b.get('eligibility') or b.get('discount_ratio') is not None for b in incoming):
        return cc_review(item, warnings + ['COLLATERAL_DETAILS_UNRESOLVED'])
    parent, errors = cc_select_parent(records, message, item, previous_id=previous_id, state=state)
    if errors:
        return cc_review(item, warnings + errors)
    if requires_prior_request and (not parent or parent.get('issues') or not parent.get('request_message_ids')
            or parent.get('request_direction') not in ('sent', 'received')
            or parent['request_direction'] == message.get('message_direction')
            or parent.get('request_sender_id') == message.get('sender_id')
            or any(len(cc_positions(parent.get('bond_items') or [], row)) != 1 for row in incoming)):
        return cc_review(item, warnings + [CC_UNRESOLVED])
    if item.get('parent_id') and (not parent or parent['record_id'] != item['parent_id']):
        return cc_review(item, warnings + [CC_UNRESOLVED])
    if parent and ('SOURCE_TEXT_INCOMPLETE' in warnings or 'IMAGE_ORIGINAL_MISSING' in warnings):
        return cc_review(item, warnings + [CC_UNRESOLVED])
    fields = {k: copy.deepcopy(v) for k, v in item.items() if v is not None and k in (
        'kind', 'request_kind', 'borrower_account_raw', 'lender_account_raw', 'account_type_raw',
        'tenor', 'counterparty_grade_raw', 'evidence_text', 'table')}
    old = parent.get('bond_items', []) if parent else []
    operation = item.get('operation')
    if operation:
        if (not parent or not incoming or any(b.get('eligibility') or b.get('discount_ratio') is not None
                                              for b in incoming)):
            return cc_review(item, warnings + [CC_UNRESOLVED])
        rows = copy.deepcopy(old)
        if operation == 'replace':
            if len(incoming) != 2 or cc_positions(old, incoming[1]):
                return cc_review(item, warnings + [CC_AMBIGUOUS])
            positions = cc_positions(old, incoming[0])
            if len(positions) != 1:
                return cc_review(item, warnings + [CC_AMBIGUOUS])
            rows[positions[0]] = copy.deepcopy(incoming[1])
        else:
            positions = []
            for row in incoming:
                if cc_positions(rows, row):
                    return cc_review(item, warnings + [CC_AMBIGUOUS])
                positions.append(len(rows))
                rows.append(copy.deepcopy(row))
        fields['kind'] = 'COLLATERAL_REQUEST'
    elif parent and reply:
        rows, positions, errors = cc_merge_updates(old, incoming, correct=bool(CC_CORRECT.search(message['raw_text'])))
        if errors:
            return cc_review(item, warnings + errors)
    elif parent:
        rows = copy.deepcopy(incoming or old)
        positions = list(range(len(rows)))
        fields['kind'] = 'COLLATERAL_REQUEST'
    else:
        rows = copy.deepcopy(incoming)
        if reply:
            # 独立结果也须检查同一行重复与冲突，不能靠另起原单绕开。
            unique = {}
            for row in rows:
                key = (*cc_identity(row), row.get('face_amount_wan'), row.get('quantity'), row.get('quantity_unit'))
                if key in unique:
                    merged, _, errors = cc_merge_updates([unique[key]], [unique[key], row])
                    if errors:
                        return cc_review(item, warnings + errors)
                    row = merged[0]
                unique[key] = row
            rows = list(unique.values())
        positions = list(range(len(rows)))
    if parent:
        record = parent
        warnings = list(dict.fromkeys(record.get('issues', []) + warnings))
        if record.get('kind') != fields['kind'] or cc_business_values(old) != cc_business_values(rows):
            prior = {k: copy.deepcopy(record.get(k)) for k in (
                'kind', 'bond_items', 'source_message_ids', 'extraction_status', 'evidence_text', 'table', 'issues')}
            record['history'] = (record.get('history', []) + [prior])[-5:]
    else:
        identity = '|'.join((message.get('source_account_id') or '', message.get('conversation_id') or '', mid, str(index)))
        record = {'record_id': item.get('record_id') or 'c-' + hashlib.sha256(identity.encode()).hexdigest()[:18],
                  'source_message_ids': [], 'counterparty_sender_id': None, 'history': [],
                  'source_account_id': message.get('source_account_id'), 'conversation_id': message.get('conversation_id')}
        if reply:
            record.update(result_direction=message.get('message_direction'), result_sender_id=message.get('sender_id'))
        else:
            record.update(request_direction=message.get('message_direction'), request_sender_id=message.get('sender_id'))
        anchor = cc_inquiry_anchor(state, message, item, cc_reference(message)[0])
        if anchor:
            record['inquiry_id'] = anchor
            if message.get('conversation_type') == 'group':
                inquiry = next(i for i in state['inquiries'] if i.get('inquiry_id') == anchor)
                record['counterparty_sender_id'] = inquiry.get('counterparty_sender_id')
        records.append(record)
    if not record.get('counterparty_sender_id') and message.get('message_direction') == 'received':
        record['counterparty_sender_id'] = message.get('sender_id')
    if not reply:
        record['request_message_ids'] = list(dict.fromkeys([*(record.get('request_message_ids') or []), mid]))
    record.update(fields)
    record.update(bond_items=rows, source_message_id=mid,
                  source_message_ids=list(dict.fromkeys([*(record.get('source_message_ids') or []), mid])),
                  source_text_complete='SOURCE_TEXT_INCOMPLETE' not in warnings,
                  verification_status='not_executed', extraction_status='needs_review' if warnings else 'parsed',
                  issues=warnings, list_changed=bool(operation or (not old and rows)),
                  reply_complete=bool(rows and not warnings and all(b.get('eligibility') for b in rows)))
    current = {k: copy.deepcopy(record[k]) for k in (*CC_FIELDS, 'counterparty_grade_raw', 'account_type_raw', 'inquiry_id')
               if record.get(k) is not None}
    current.update(fields)
    current.update(record_id=record['record_id'], bond_items=[copy.deepcopy(rows[i]) for i in positions])
    if warnings:
        current.update(issues=warnings, extraction_status='needs_review')
    return record, current, warnings


def cc_can_withdraw(target, message, ref):
    sent = target.get('request_message_ids') or (target.get('source_message_ids') or [])[:1]
    return (ref in sent and bool(target.get('request_sender_id'))
            and target['request_sender_id'] == message.get('sender_id')
            and target.get('request_direction') == message.get('message_direction')
            and all(not target.get(k) or target[k] == message.get(k) for k in ('source_account_id', 'conversation_id')))


def cc_withdraw(records, message):
    """只撤本人明确指向的送券消息。撤回通知不充当新的券表、答复或成交指令。"""
    ref, _, error = cc_reference(message)
    extra = message.get('withdrawn_message_id')
    if extra is not None:
        if not isinstance(extra, str) or not extra.strip() or (ref and extra != ref):
            error = 'REFERENCE_ID_CONFLICT'
        else:
            ref = extra
    targets = [r for r in records if ref and ref in (r.get('source_message_ids') or [])]
    if not targets and CC_WITHDRAW_MARKER.match(message['raw_text']):
        # 其他业务的 IM 撤回仍由其原有处理器负责。
        return False, []
    # 一条送券消息可以按账户拆成多张表。先核实所有记录的发送人和来源，再整体撤回。
    if (error or not targets or message.get('source_text_complete') is False
            or not all(cc_can_withdraw(target, message, ref) for target in targets)):
        return True, [CC_UNRESOLVED]
    for target in targets:
        if target.get('status') not in ('cancelled', 'withdrawn'):
            target.update(status='withdrawn', withdrawn_message_id=message['message_id'],
                          withdrawn_source_message_id=ref, reply_complete=False)
    return True, []


def _cc_model_items(model_items, message):
    """没有明确送券动作的金额和流程说明不触发送券，仍逐项执行单据原有校验。"""
    if not isinstance(model_items, list):
        return cc_validator(model_items, message)
    raw = cc_text(message.get('raw_text') or '')
    process = (not cc_reference(message)[1] and not message.get('reply_snapshot')
               and re.search(r'\d+(?:\.\d+)?\s*(?:[亿万]|kw|[kwe])', raw, re.I)
               and re.search(r'[对验兑看]券', raw)
               and re.search(r'之后|后续|回头|届时|到时|一会|稍|等|待|看看|以后|后面', raw)
               and not re.search(r'请|麻烦|帮我|给我|发我|发来|立即|现在|重新|上面|刚才|这[几批只]|'
                                 r'清单|明细|[对验看]一下|核对|代码|券码|(?<!\d)\d{6,12}(?!\d)', raw))
    prepared = []
    for item in model_items:
        if isinstance(item, dict) and item.get('kind') == 'COLLATERAL_REQUEST' and item.get('bond_items') == []:
            # 仅模型明确标注为无券咨询时，可忽略共用结构的空评级。归类前保留其他记录的错类证据。
            if item.get('request_kind') == 'consultation' and item.get('counterparty_grade_raw') is None:
                item = {k: v for k, v in item.items() if k != 'counterparty_grade_raw'}
            if (process and item.get('request_kind', 'request') == 'request'
                    and not any(item.get(k) for k in ('borrower_account_raw', 'lender_account_raw', 'tenor', 'account_type_raw'))):
                item = dict(item, request_kind='consultation')
        prepared.append(item)
    items, issues = cc_validator(prepared, message)
    if issues == ['UNKNOWN_ITEM_FIELDS'] and len(prepared) > 1:
        # 无效字段仅拒绝所在单据。其他单据从原始字段重新校验，保留原错误供复核。
        valid = [item for item in prepared if cc_validator([item], message)[1] != ['UNKNOWN_ITEM_FIELDS']]
        if valid:
            items, remaining = cc_validator(valid, message)
            issues.extend(remaining)
    return items, issues


def attach_collateral(output, message, model_items=None, candidate=None, images_missing=False):
    """Attach visible message facts and the conversation's current collateral view."""
    state = output['state']
    existing_records = state.get('collateral_records', [])
    mid = message['message_id']
    output['message_items'] = []
    quoted = output.get('quote_results') and all(q.get('condition_schema_version') for q in output['quote_results'])
    output['message_intents'] = ['REPO_QUOTE'] if quoted else []
    # 回滚、重传、过滤或过期消息均不允许写入。
    applied = state.get('last_message_id') == mid and mid in state.get('seen_message_ids', [])
    if (not applied or output.get('privacy_filtered')
            or output.get('processing_status') in ('duplicate', 'security_blocked')
            or mid in state.get('collateral_seen_ids', [])):
        output['collateral_results'] = copy.deepcopy(existing_records)
        return output
    instant = globals().get('_instant')
    if instant is None:
        from huaxia.context_engine import _instant as instant
    if state.get('last_message_time') and instant(message) < instant({'message_time': state['last_message_time']}):
        output['collateral_results'] = copy.deepcopy(existing_records)
        return output
    candidate = candidate or cc_candidate(message, state)
    withdrawing = candidate and candidate.get('operation') == 'withdraw'
    if quoted and not withdrawing and not (candidate and (candidate.get('mixed') or any(i.get('bond_items') for i in candidate['items']))):
        output['collateral_results'] = copy.deepcopy(existing_records)
        return output
    records = state.setdefault('collateral_records', [])
    previous_id = cc_previous_id(state, mid)
    issues, items = [], []
    if withdrawing:
        handled, issues = cc_withdraw(records, message)
        if handled:
            output.setdefault('message_analysis', {'intent': 'OTHER'}).update(collateral_only=True, observation_only=True)
    elif candidate:
        items, issues = cc_checked_document(candidate, message)
    else:
        bound = cc_short_reply(message, state)
        if bound is not None:
            items, issues = bound['items'], bound['issues']
            if issues:
                output['message_items'] = [cc_review(items[0], issues)[1]]
                items = []
        elif model_items:
            items, issues = _cc_model_items(model_items, message)
    # 非请求项会在 cc_apply_item 中忽略，不能仅因模型返回了占位项就消耗本轮去重编号。
    if issues or any(i.get('request_kind', 'request') == 'request' for i in items or []):
        state['collateral_seen_ids'] = (state.get('collateral_seen_ids', []) + [mid])[-1000:]
    for index, item in enumerate(items or []):
        warnings = ['IMAGE_ORIGINAL_MISSING'] if images_missing else []
        if candidate and candidate.get('operation'):
            item['operation'] = candidate['operation']
        if candidate and not candidate.get('tables'):
            warnings.extend(candidate.get('issues', []))
        warnings.extend((item.get('table') or {}).get('issues', []))
        _, current, errors = cc_apply_item(records, message, item, issues=warnings, previous_id=previous_id,
                                           index=index, state=state,
                                           requires_prior_request=bool(candidate and candidate.get('requires_prior_request')))
        if current:
            output['message_items'].append(current)
        issues.extend(errors)
    if len(records) > 50:
        state['collateral_records'] = records[-50:]
        issues.append('COLLATERAL_HISTORY_WINDOW_LIMIT')
    output['collateral_results'] = copy.deepcopy(state['collateral_records'])
    # 仅给当轮诊断分配独立追踪号，不生成业务券单、也不进入下一轮候选。
    for index, item in enumerate(output['message_items']):
        if (item.get('kind') == 'COLLATERAL_RESULT' and CC_UNRESOLVED in item.get('issues', [])
                and not item.get('table') and not item.get('record_id')
                and (not records or item.get('bond_items') and
                     (CC_AMBIGUOUS in item['issues'] or message.get('conversation_type') == 'group'))):
            scope = '|'.join((message['source_account_id'], message['conversation_id'], mid, str(index)))
            diagnostic_id = 'diagnostic-' + hashlib.sha256(scope.encode()).hexdigest()[:18]
            sender = message.get('sender_id') if message.get('message_direction') == 'received' else None
            output['collateral_results'].append(dict(
                copy.deepcopy(item), diagnostic_only=True, record_id=diagnostic_id, history=[], counterparty_sender_id=sender,
                source_message_id=mid, source_message_ids=[mid],
                source_text_complete=message.get('source_text_complete', True), verification_status='not_executed'))
    output['message_intents'] = list(dict.fromkeys(output['message_intents'] + [i['kind'] for i in output['message_items']]))
    if issues:
        problems = list(output.get('issues', []))
        for code in dict.fromkeys(issues):
            problem = {'message_id': mid, 'code': code}
            if problem not in problems:
                problems.append(problem)
        output['issues'] = problems
        output['processing_status'] = 'needs_clarification'
    return output
