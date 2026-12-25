"""现券上下文引擎：成交修订、严格改成交、产品户修订与历史成交封存。"""
from __future__ import annotations

import copy
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        ACCOUNT_KEYWORDS_RE, BOND_NAME_QUOTE_RE, CONDITIONAL_RE, QUESTION_MARKER_RE, _AGREEMENT_CLAUSE_RE,
        _AMEND_REFUSAL, _AMEND_TRADE_PREFIX, _CP_LABEL, _CP_RENAME_RE, _CP_RENAME_REJECT, _DEAL_AMEND_ARM_RE,
        _DEAL_AMEND_KEYS, _DEAL_CHAIN_SUPPLEMENT_KEYS, _DEAL_CHAIN_TOP_KEYS, _DEAL_SUPPLEMENT_KEYS,
        _EXPLICIT_VOL_UNIT_RE, _LOCKED_DEAL_FIELD_AMEND_RE, _NAMED_TRADE_PARTY, _NEW_INQUIRY_VOLUME_RE,
        _NON_DEAL_CHANGE, _OFFER_PRICE_KEYS, _PREVIOUS_TERMS, _PREVIOUS_TRADE_RE, _PRODUCT_AMEND_NON_ASSERTIVE,
        _PRODUCT_CHANGE_RE, _PRODUCT_LABEL_RE, _SETTLE_AMEND_RE, _STANDALONE_CORRECTION_HEADER_RE,
        _TICKET_AGREEMENT, _TICKET_CORRECTION_RE, _TICKET_INST_EXTRACT_RE, _TICKET_PARTY_LABEL,
        _TICKET_TRANSFER, _TRADE_PRICE_MOVE, _TRANSFER_ACCOUNT_LABEL, _amends_deal_volume,
        _bond_identity_conflict, _bond_name_matches, _norm_compare_text, _parse_explicit_price_amend,
        _resolve_transfer_label_roles, _set_size_parts, _standalone_product, _ticket_has_code, _ticket_party,
        _ticket_party_matches, classify_institution_tier, enrich_delivery_date_fields, extract_identity_profile,
        format_deal_price_display, norm_spot_text, original_business_span, parse_amount_expression,
        parse_single_volume, resolve_delivery_date, spot_product_owner, strip_broker_decor,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _agreement_conflict, _business_date, _counterparty_names_compatible, _deal_bond_same,
        _deal_by_id, _deal_for_inquiry, _deal_message_time, _deal_on_message_day, _dialog_institution,
        _is_focus_closed, _link_message_entity, _live_deals, _norm_char_offsets, _norm_cp_name,
        _norm_deal_bond_name, _norm_settlement_key, _num_close, _opposite_institution_conflict,
        _restore_booked_inquiry, _same_ticket_prices, _supplement_ticket_prices, _sync_closed_size,
        _ticket_institution, _valid_trade_size,
    )
    from huaxia.spot_context.reference_ctx import (
        _build_reference_context, _has_explicit_live_deal_ref, _lot_is_referenced, _lot_reference_ids,
        _reply_deals, _reply_targets_deal,
    )
    from huaxia.spot_context.inquiry_ops import _record_amendment

def _seal_prior_deals(state: dict, prior: dict[str, dict], *, allow_withdraw: bool) -> None:
    """硬规则：已有成交只有被授权的改成交能改白名单字段。债券与方向一律还原；价格仅在明确引用成交单改价时放行。"""
    allowed = {str(x) for x in (state.pop('_deal_amend_allow', []) or [])}
    price_allowed = {str(x) for x in (state.pop('_deal_price_amend_allow', []) or [])}
    supplement_allowed = {str(x) for x in (state.pop('_deal_supplement_allow', []) or [])}
    confirm_allowed = {str(x) for x in (state.pop('_deal_confirm_allow', []) or [])}
    born = state.pop('_deal_born', {}) or {}
    snaps = dict(prior)
    snaps.update(born)
    deals = state.setdefault('deals', [])
    by_id = {str(d.get('deal_id')): d for d in deals if d.get('deal_id')}
    # S7：成交后账户分配只补写本方户名与分配明细，封印时保留这几个字段，其余字段照常还原
    supplement_values = {
        did: {k: copy.deepcopy((by_id[did].get('fields') or {}).get(k)) for k in _DEAL_SUPPLEMENT_KEYS}
        for did in supplement_allowed
        if did in by_id
    }
    # 确认链：本轮被确认单确认的成交，保留状态、版本、确认链与补充的非锁定字段（债券、价格、方向、量照常还原）
    confirm_values = {
        did: (
            {k: copy.deepcopy((by_id[did].get('fields') or {}).get(k)) for k in _DEAL_CHAIN_SUPPLEMENT_KEYS if k in (by_id[did].get('fields') or {})},
            {k: copy.deepcopy(by_id[did].get(k)) for k in _DEAL_CHAIN_TOP_KEYS if k in by_id[did]},
        )
        for did in confirm_allowed
        if did in by_id
    }
    # 只能补原来缺失的价型，已锁定的任何价格都不能覆盖。
    for did, (confirmed, _) in confirm_values.items():
        original = (snaps.get(did) or {}).get('fields') or {}
        current = by_id[did]['fields']
        if _same_ticket_prices(original, current):
            confirmed.update({k: current[k] for k in _OFFER_PRICE_KEYS
                              if original.get(k) is None and current.get(k) is not None})
    for deal_id, snap in snaps.items():
        current = by_id.get(deal_id)
        if current is None:
            deals.append(copy.deepcopy(snap))
            continue
        snap_fields = copy.deepcopy(snap.get('fields') or {})
        if deal_id in allowed:
            deal_keys = (
                _DEAL_AMEND_KEYS | {'yield_pct', 'net_price', 'full_price', 'price_form', 'price_display'}
                if deal_id in price_allowed
                else _DEAL_AMEND_KEYS
            )
            current_fields = current.setdefault('fields', {})
            for key, value in list(current_fields.items()):
                if key not in deal_keys:
                    current_fields[key] = copy.deepcopy(snap_fields.get(key))
            for key, value in snap_fields.items():
                if key not in deal_keys:
                    current_fields[key] = copy.deepcopy(value)
            if current.get('status') != snap.get('status') and not (allow_withdraw and current.get('status') == 'withdrawn'):
                current['status'] = snap.get('status')
            continue
        current['fields'] = snap_fields
        if not (allow_withdraw and current.get('status') == 'withdrawn'):
            current['status'] = snap.get('status')
        if allow_withdraw and current.get('status') == 'withdrawn':
            continue
        for key in ('version', 'updated_message_id', 'confirmation_stage', 'evidence_text'):
            if key in snap:
                current[key] = copy.deepcopy(snap.get(key))
    for did, vals in supplement_values.items():
        cur = by_id.get(did)
        if cur is None:
            continue
        cur_fields = cur.setdefault('fields', {})
        for k, v in vals.items():
            cur_fields[k] = v
    for did, (f_vals, top_vals) in confirm_values.items():
        cur = by_id.get(did)
        if cur is None:
            continue
        cur.setdefault('fields', {}).update(f_vals)
        cur.update(top_vals)


def _refresh_deal_results(state: dict, deal_results: list[dict]) -> None:
    by_id = {str(d.get('deal_id')): d for d in (state.get('deals') or []) if d.get('deal_id')}
    # 同一条消息内先列单再更正时，只发布该编号最终状态。不同成交编号保持原顺序。
    refreshed = []
    seen = set()
    for item in deal_results:
        did = str((item or {}).get('deal_id') or '')
        if did and did in seen:
            continue
        seen.add(did)
        refreshed.append(copy.deepcopy(by_id[did]) if did in by_id else item)
    deal_results[:] = refreshed


def _confirm_deal_revision(state, deal, mid, evidence=None):
    revision = deal.get('last_revision') or {}
    if evidence is not None and any(op['field'] in ('our_account_raw', 'counterparty_account_raw')
                                    and op['field'] not in evidence for op in revision.get('operations') or []):
        return
    if (revision.get('source_message_id') and revision['source_message_id'] != mid
            and revision.get('version') == deal.get('version')):
        state['sources'][mid].setdefault('confirmed_deals', {})[deal['deal_id']] = {
            k: ev.get('confirmation', ev) for k, ev in (evidence or {}).items()
        }
        _link_message_entity(state, mid, deal['deal_id'])


def _implicit_amend_candidates(state: dict, message: dict, text: str) -> list[dict]:
    if message.get('target_quote_id') or _build_reference_context(state, message)['has_reference']:
        return _reply_deals(state, message)
    live = [d for d in _live_deals(state) if _deal_on_message_day(state, d, message)]
    if live and _PREVIOUS_TRADE_RE.search(text):
        # 先定位再验证有效性。上一笔已撤销、跨日或同条有多笔，不能跳过失效记录改到更早的成交。
        all_deals = state['deals']
        seen = state.get('seen_message_ids') or []
        links = state.get('message_quote_links', {})
        ids = links.get(seen[-2], ()) if len(seen) >= 2 else ()
        linked = [d for d in all_deals if d['deal_id'] in ids]
        if not linked:
            latest = all_deals[-1].get('source_message_id')
            linked = [d for d in all_deals if d.get('source_message_id') == latest]
        eligible = {d['deal_id'] for d in live}
        return linked if all(d['deal_id'] in eligible for d in linked) else []
    return live


def _unique_amend_deal(state: dict, message: dict) -> dict | None:
    """改成交不能在多笔成交里猜。引用优先，其次是已经声明过的那笔，最后才是会话里唯一的一笔。"""
    if _build_reference_context(state, message)['has_reference'] or message.get('target_quote_id'):
        return _reply_targets_deal(state, message)
    pending = _deal_by_id(state, state.get('pending_deal_amend_id'))
    if pending is not None and _deal_on_message_day(state, pending, message):
        return pending
    live = _implicit_amend_candidates(state, message, message.get('raw_text') or '')
    if len(live) == 1 and not any(not _is_focus_closed(state, i) for i in _active_inquiries(state)):
        return live[0]
    return None


def _ticket_identity_matches(fields: dict, ticket: dict) -> bool:
    side = ticket.get('our_direction')
    return (
        _deal_bond_same(fields, ticket)
        and (not side or side == fields.get('our_direction'))
        and (_same_ticket_prices(fields, ticket)
             or (ticket.get('amend_only') and not any(ticket.get(k) is not None for k in _OFFER_PRICE_KEYS)))
    )


def _amendment_name_matches(fields: dict, ticket: dict) -> bool:
    """改成交须同时核对明示的名称和代码，允许同一期次的简称和全称。"""
    a = _norm_deal_bond_name(fields.get('bond_name'))
    b = _norm_deal_bond_name(ticket.get('bond_name'))
    if not a or not b or a == b:
        return True
    if _bond_identity_conflict(a, b):
        return False
    return a in b or b in a


def _is_ticket_block_line(line: str) -> bool:
    """判断前序行是否属于同一连续成交单块（用于将独立「更正：」块头传播给同块内后续多笔成交单）。"""
    s = strip_broker_decor(line).strip()
    if not s or _AMEND_REFUSAL.search(s) or CONDITIONAL_RE.search(s):
        return False
    return bool(
        _TICKET_TRANSFER.search(s)
        or _TICKET_PARTY_LABEL.search(s)
        or _ticket_has_code(s)
        or BOND_NAME_QUOTE_RE.search(s)
        or '机器人' in s
        or '单券汇总' in s
    )


def _ticket_amend_target(state: dict, message: dict, deal_dict: dict, *, separate_legs=False,
                         reserved=()) -> tuple[dict | None, bool]:
    """先定位显式修改或引用。普通回执另按同日约定号、券方向量价核对。"""
    raw = norm_spot_text(str(message.get('raw_text') or ''))
    ev = norm_spot_text(str(deal_dict.get('evidence_text') or ''))
    # 只看本行和紧邻（或连续单据块顶部）的单独改口前缀。拼在下一行的问句、否定或另一段标题不影响当前成交。
    prior = raw.partition(ev)[0].rstrip().splitlines() if ev and ev in raw else []
    rest = ''
    for prev_raw in reversed(prior):
        prev_clean = strip_broker_decor(prev_raw).strip()
        if not prev_clean:
            break
        if _STANDALONE_CORRECTION_HEADER_RE.fullmatch(prev_clean):
            rest = prev_clean
            break
        if not _is_ticket_block_line(prev_raw):
            break
    # 成交单证据可能连带了行首项号、中介标签或括号改口词（「【更正】…」「1) 更正：…」「【国利】1) 【更正】…」）
    ev_clean = strip_broker_decor(ev).lstrip() if ev else ''
    ev_clean = re.sub(r'^(?:[(（]?\d{1,3}[)）\.、]\s*)+', '', ev_clean)
    ev_clean = re.sub(r'^[【\[]\s*(更正|订正|修正|纠正|修改成交|改成交)\s*[】\]]', r'\1 ', ev_clean)
    ev_head = re.split(r'【|(?<!\d)\d\s*[)）]|\d{6,9}', ev_clean, maxsplit=1)[0] if ev_clean else ''
    prefix = rest + ' ' + ev_head
    correction = bool(deal_dict.get('amend_only') or _TICKET_CORRECTION_RE.search(prefix)
                      or _amends_deal_volume(prefix))
    if (_AMEND_REFUSAL.search(prefix) or CONDITIONAL_RE.search(prefix)
            or QUESTION_MARKER_RE.search(ev) or CONDITIONAL_RE.search(ev)):
        return None, True
    reference = _build_reference_context(state, message)
    if reference['has_reference'] or message.get('target_quote_id'):
        candidates = _reply_deals(state, message)
        if not candidates and not correction and not reference['diverged']:
            refs = _lot_reference_ids(message, reference)
            return None, not any(
                _lot_is_referenced(obj, refs) and _deal_bond_same(obj['fields'], deal_dict)
                for obj in [*state['quotes'], *state['inquiries']]
            )
    elif state.get('pending_deal_amend_id'):
        candidates = [d for d in _live_deals(state) if d['deal_id'] == state['pending_deal_amend_id']
                      and _deal_on_message_day(state, d, message)]
    elif correction:
        candidates = _implicit_amend_candidates(state, message, prefix)
    else:
        return None, False
    # 一条引用只约束与它对应的分笔。原单已分配给同文另一张时，独立完整新单仍可自行判断。
    # 明示的更正若争用同一目标，必须报冲突，不能按新成交放行。
    if reserved and candidates:
        candidates = [d for d in candidates if d['deal_id'] not in reserved]
        if not candidates:
            return None, correction
    compatible = [
        d for d in candidates if _ticket_identity_matches(d['fields'], deal_dict)
        and _amendment_name_matches(d['fields'], deal_dict)
        and not _agreement_conflict(d['fields'], deal_dict)
    ]
    if separate_legs and not correction and candidates and not compatible:
        # 旧消息也可能含多笔。剩下的被引行均与本行无关时，不能让它们挡住完整新单。
        return None, False
    if deal_dict.get('agreement_no'):
        numbered = [d for d in compatible if d['fields'].get('agreement_no') == deal_dict['agreement_no']]
        compatible = numbered or compatible
    return (compatible[0], False) if len(compatible) == 1 else (None, True)


def _ticket_product_prefixes(remainder: str, positions: list[int]) -> tuple[dict, str]:
    """按正式单在原消息中的位置，取出它前面的产品改口。后置口语继续走常规入口。"""
    before = {}
    if not positions or not _PRODUCT_CHANGE_RE.search(remainder):
        return before, remainder.strip()
    ticket_idx = 0
    chars = list(remainder)
    for row in re.finditer(r'[^\n]+', remainder):
        line = row[0].strip()
        if not line or not _PRODUCT_LABEL_RE.search(line) or not _PRODUCT_CHANGE_RE.search(line):
            continue
        start = row.end() - len(row[0].lstrip())
        while ticket_idx < len(positions) and positions[ticket_idx] <= start:
            ticket_idx += 1
        if ticket_idx == len(positions):
            break
        before.setdefault(ticket_idx, []).append(line)
        chars[row.start():row.end()] = ' ' * len(row[0])
    return before, ''.join(chars).strip()


def _short_amendment_targets_unique(state: dict, message: dict, tickets: list[dict]) -> bool:
    """同一行更正先核齐全部目标，避免一处券码与名称矛盾时先写另一笔。"""
    seen = set()
    for ticket in tickets:
        target, conflict = _ticket_amend_target(state, message, ticket)
        if conflict or not target or target['deal_id'] in seen:
            return False
        seen.add(target['deal_id'])
    return True


def _ticket_product(raw, profile):
    """分开保留交易主体的全称和产品名。机构后括号中的明确户名优先。"""
    if not raw:
        return None
    text = str(raw).strip()
    if text in (profile.get('own_account_names') or ()):
        return text
    if text in (profile.get('org_aliases') or ()):
        return None
    account = re.search(r'[（(]([^()（）]+)[）)]$', text)
    candidate = account[1].strip() if account else text
    if (re.search(r'\d+\s*号|产品|资管计划|资产管理计划|专户|集合计划', candidate)
            or ACCOUNT_KEYWORDS_RE.fullmatch(candidate)
            or (re.search(r'(?<!\d)\d{1,6}[A-Za-z]?$', candidate) and (
                re.search(r'(?:信托|基金|理财|证券|资管|资产管理)[\u4e00-\u9fffA-Za-z]', candidate)
                or any(p in candidate for p in profile.get('own_managed_series') or ())))
            or any(candidate.startswith(p) for p in profile.get('own_product_prefixes') or ())):
        return candidate
    return None


def _map_ticket_parties(fields, profile):
    """方向可由名称、会话机构或配对询价确定，形成同一份我方、对方账户投影。"""
    side = fields.get('our_direction')
    if side not in ('bid', 'ofr'):
        return
    mine, other = ('buyer_raw', 'seller_raw') if side == 'bid' else ('seller_raw', 'buyer_raw')
    if fields.get(other):
        fields['counterparty_name'] = fields[other]
    for raw_key, account_key in ((mine, 'our_account_raw'), (other, 'counterparty_account_raw')):
        raw = fields.get(raw_key)
        labelled = fields.pop(raw_key.replace('_raw', '_account_raw'), None)
        product = labelled or fields.get(account_key) or _ticket_product(raw, profile)
        if product:
            fields[account_key] = product
            if raw_key == other and raw and not labelled:
                bracket = re.fullmatch(r'(.+?)\s*[（(]([^()（）]+)[）)]', raw)
                if bracket and bracket[2].strip() == product:
                    fields['counterparty_name'] = bracket[1].strip()


def _product_key(name):
    return re.sub(r'(?<=\d)号$', '', _norm_compare_text(name)).upper()


def _ticket_product_position(raw, token, party, start, end, *, own, message_direction=None, identity_profile=None):
    """同一份回执两侧可写同一简称，须在对应买卖方区间内查找。"""
    labels = list(_TICKET_PARTY_LABEL.finditer(raw, start, end))
    if labels:
        for i, label in enumerate(labels):
            if (label[1][0] == '买') == (party == 'buyer_raw'):
                start = label.end()
                if i + 1 < len(labels):
                    end = labels[i + 1].start()
                break
        else:
            return -1
    elif transfer := _TICKET_TRANSFER.search(raw, start, end):
        product_labels = list(_TRANSFER_ACCOUNT_LABEL.finditer(raw, transfer.end(), end))
        left_p, right_p = _ticket_party(transfer[1]), _ticket_party(transfer[3])
        resolved_labels = _resolve_transfer_label_roles(
            product_labels,
            raw,
            end_limit=end,
            right_side='卖' if transfer[2] == '买自' else '买',
            message_direction=message_direction,
            identity_profile=identity_profile,
            parties=(left_p, right_p),
        )
        for label, right, target_side, _ in resolved_labels:
            if not (label['pside'] or ''):
                continue
            if target_side in ('买', '卖'):
                matches = (target_side == '买') == (party == 'buyer_raw')
            else:
                matches = (target_side == '本') == own
            if matches:
                return raw.find(token, label.end(), right)
        if (transfer[2] == '买自') == (party == 'buyer_raw'):
            start, end = transfer.start(1), transfer.start(2)
        else:
            start = transfer.start(3)
    pos = raw.find(token, start, end)
    if pos < 0:
        # 原文可能含全角括号、\r\n 等，在逐字归一文本上查找后映回原文坐标，只接受等长命中。
        text, offs = _norm_char_offsets(raw)
        key = norm_spot_text(token)
        lo = next((i for i, o in enumerate(offs) if o >= start), len(text))
        hi = next((i for i, o in enumerate(offs) if o >= end), len(text))
        hit = text.find(key, lo, hi) if key else -1
        if hit >= 0 and offs[hit + len(key)] - offs[hit] == len(token):
            pos = offs[hit]
    return pos


def _deal_products(message, fields, deal, issues, *, start=0, end=None):
    """只在本条原文、本张单据、本方或对手已确定的户名跨度上查候选。"""
    raw = str(message.get('raw_text') or '')
    original = (deal or {}).get('fields') or {}
    profile = extract_identity_profile(message)
    msg_dir = message.get('message_direction')
    proof = {}
    for field in ('our_account_raw', 'counterparty_account_raw'):
        token = fields.get(field)
        if not token:
            continue
        own = field == 'our_account_raw'
        direction = fields.get('our_direction') or original.get('our_direction')
        party = 'buyer_raw' if (direction == 'bid') == own else 'seller_raw'
        pos = _ticket_product_position(
            raw, token, party, start, len(raw) if end is None else end,
            own=own, message_direction=msg_dir, identity_profile=profile,
        )
        ev = {'source_message_id': str(message['message_id']), 'raw_token': token, 'match_source': 'raw'}
        span = original_business_span(message, pos, pos + len(token)) if pos >= 0 else None
        if span:
            ev.update(start=span[0], end=span[1], raw_token=raw[pos:pos + len(token)])
            resolver = message.get('_product_resolver')
            if own and callable(resolver):
                ev.update(resolver(ev, field))
        if not own:
            # 对手户不进入产品主数据，不复用旧版本曾绑定的标准名或主键。
            proof[field] = ev
            continue
        old = original.get(field)
        prior = ((deal or {}).get('product_evidence') or {}).get(field) or {}
        value = ev.get('standard_name') or token
        same_id = ev.get('product_id') and prior.get('product_id') == ev['product_id']
        same_name = _product_key(old) in (_product_key(value), _product_key(token)) or (
            prior.get('raw_token') and _product_key(prior['raw_token']) == _product_key(token))
        conflict = same_name and prior.get('product_id') and ev.get('product_id') and not same_id
        if conflict or ev['match_source'] == 'review':
            issues.append({'code': 'DEAL_PRODUCT_AMBIGUOUS', 'source': 'deal_terms', 'message_id': message['message_id'],
                           'target_ref': (deal or {}).get('deal_id'), 'field': field, 'suggestion': token,
                           'reason': '同名产品主键不一致，保留原值待核' if conflict else '产品候选同分或归属冲突，保留原值待核'})
            if old:
                fields.pop(field, None)
                fields.pop(party, None)
                continue
        elif old and (same_id or (same_name and not ev.get('product_id'))):
            value = old
            if original.get(party) and fields.get(party):
                fields[party] = original[party]
            if prior:
                ev = {**prior, 'confirmation': ev}
        fields[field] = value
        proof[field] = ev
    return proof


def _amend_product_name(value, profile):
    """户名后的份额或类别括注属于产品，不能按机构下的账户截取。"""
    if value and re.search(r'\d+号\s*[（(][^()（）]+[）)]$', value):
        return _standalone_product(value)
    return _ticket_product(value, profile)


def _account_mention(value, evidence):
    """只使用与当前户名一致的原文证据，避免旧版本简称复活。"""
    if value and evidence:
        token = evidence.get('raw_token')
        if token and _product_key(evidence.get('standard_name') or token) == _product_key(value):
            return token
    return value


def _amend_product_for_side(value, role, deal, message, profile):
    """先校验机构与成交侧，再核对实际户名。改户与回答问户共用同一归属判断。"""
    fields = deal['fields']
    mine = role == 'our_account_raw'
    text = norm_spot_text(value).strip()
    aliases = tuple(profile.get('org_aliases') or ()) + (message.get('our_institution'),)
    peers = (_ticket_institution(fields), _dialog_institution(message))
    wrapped = re.fullmatch(r'([^()]+?)\s*(?:\(([^()]*(?:\([^()]+\)[^()]*)?)\)|[-—]\s*(.+))', text)
    if wrapped and not _ticket_product(wrapped[1].strip(), profile):
        outer = wrapped[1].strip()
        inner = (wrapped[2] or wrapped[3] or '').strip()
        local = any(outer == alias or (len(alias) > 2 and _ticket_party_matches(outer, alias))
                    for alias in aliases if alias)
        peer = any(_ticket_party_matches(outer, name) for name in peers if name)
        if local or peer:
            if local == peer or local != mine or not _amend_product_name(inner, profile):
                return None
            value = inner
        elif (wrapped[2] and _TICKET_INST_EXTRACT_RE.fullmatch(outer)
              and not (mine and classify_institution_tier(value, profile) > 0)):
            # 未知机构不能替换交易主体。已配置的受托、通道产品原名仍可使用。
            return None
    # 无分隔符时仅用“完整机构 + 原户名”核实旧户，不从信托产品等自由文本里猜机构边界。
    key = _product_key(value)

    def matches_account(field, institutions):
        old = fields.get(field)
        if not old:
            return False
        mention = _account_mention(old, (deal.get('product_evidence') or {}).get(field))
        names = {_product_key(old), _product_key(mention)}
        return key in names or any(key == _product_key(inst) + name
                                   for inst in institutions if inst for name in names if name)

    own_product = matches_account('our_account_raw', aliases)
    peer_product = matches_account('counterparty_account_raw', peers)
    if mine and peer_product and not own_product:
        return None
    if not mine and not peer_product and (own_product or classify_institution_tier(value, profile) >= 1):
        return None
    return value


def _deal_product_dialogue(state, message, text, reference, pending, issues):
    """问户只绑定当日唯一成交。下一轮须由所问一侧明确作答，显式引用优先。"""
    if not state.get('deals') or message.get('conversation_type') == 'group' or not text or len(text) > 260:
        return None
    text = strip_broker_decor(text).strip(' \t,。!~')
    mid = str(message['message_id'])
    sent = message.get('message_direction') == 'sent'
    quoted = reference['has_reference'] or message.get('target_quote_id')
    label = _PRODUCT_LABEL_RE.search(text)
    asking = (label and label['field'] and not _PRODUCT_CHANGE_RE.search(text)
              and re.search(r'哪[只个一款家笔边]|什么|[?？]|请问|(?:发|给|提供|报|补|告诉)(?:我|下|一下|个)'
                            r'|(?:请|麻烦|烦请)(?:发|给|提供|告知|告诉)', text))
    if not asking and not pending:
        return None
    if re.search(r'询价|报价|出给|卖给|买自|分配|分别|各放|\b(?:bid|ofr|offer)\b', text, re.I):
        return None
    agreements = _TICKET_AGREEMENT.findall(text)
    matches = _implicit_amend_candidates(state, message, text)
    if agreements:
        matches = [d for d in matches if len(agreements) == 1 and d['fields'].get('agreement_no') == agreements[0].upper()]
        text = _AGREEMENT_CLAUSE_RE.sub('', text).strip(' \t,;:')
    if asking:
        if (CONDITIONAL_RE.search(text) or re.search(r'不要|不必|不用|不是|暂缓|别发|取消|否认|改价|改量', text)):
            return False
        codes = re.findall(r'(?<![A-Za-z\d])(\d{6,9})(?:\.(IB|SH|SZ|BJ))?(?![A-Za-z\d])', text, re.I)
        if codes:
            matches = [d for d in matches if len(codes) == 1 and d['fields'].get('bond_code') == codes[0][0]
                       and (not codes[0][1] or d['fields'].get('market') == codes[0][1].upper())]
        names = {m[0] for m in _bond_name_matches(text)}
        if names:
            matches = [d for d in matches if names == {d['fields'].get('bond_name')}]
        if len(matches) != 1:
            issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
            return False
        target = matches[0]
        party = re.search(r'(买入?方|卖出?方|本方|我方|你方|贵方|对方|对手方?)', text)
        own = spot_product_owner(party[0], message.get('message_direction'),
                                 target['fields'].get('our_direction')) if party else not sent
        if own is None:
            return False
        field = 'our_account_raw' if own else 'counterparty_account_raw'
        state['pending_deal_product_question'] = {
            'deal_id': target['deal_id'], 'field': field, 'source_message_id': mid, 'trade_day': _business_date(message),
        }
        _link_message_entity(state, mid, target['deal_id'])
        return False

    parts = [part.strip() for part in re.split(r'[,;\n]', text) if part.strip()]
    if not parts or _AMEND_REFUSAL.search(text) or CONDITIONAL_RE.search(text) or _PRODUCT_CHANGE_RE.search(parts[0]):
        return None
    if _PRODUCT_AMEND_NON_ASSERTIVE.search(text) or re.search(
            r'净价|全价|收益率|成交|行权|到期|改量|撤回|我看看|我问问|我确认|或者|还是|备选|打算|拟用', text):
        return None
    body = re.sub(r'^(?:我方|本方|我们的?|收款|付款)?(?:产品(?:名称|名|户)?|户名|账户)?\s*(?:是|为|用|走|放在?|[:：])?\s*', '', parts[0])
    name = _ticket_party(body)
    profile = extract_identity_profile(message, state)
    product = _standalone_product(name) or (name if _ticket_product(name, profile) else None)
    if (not product or not re.fullmatch(r'[\u4e00-\u9fffA-Za-z0-9()（）·_.\- ]{2,100}', product)
            or len(re.findall(r'\d+\s*号', product)) > 1 or re.search(r'买入|卖出|清算|约定|[0-9](?:万|亿)', product)):
        return None
    clearing = None
    for part in parts[1:]:
        settle = _SETTLE_AMEND_RE.fullmatch(part)
        if settle:
            value = settle[1] or settle[2]
            if clearing or not resolve_delivery_date(value, message.get('message_time')):
                return False
            clearing = value
        elif not re.fullmatch(r'(?:询价留痕人?|留痕人?|联系人|交易员|经办人|QT号?|电话).+|[\u4e00-\u9fff]{2,4}', part, re.I):
            return None
    field = 'our_account_raw' if sent else 'counterparty_account_raw'
    if pending and (not quoted or reference.get('ref_message_id') == pending['source_message_id']):
        matches = [d for d in matches if d['deal_id'] == pending['deal_id']]
        if (pending['trade_day'] != _business_date(message) or field != pending['field']
                or (state['sources'].get(pending['source_message_id']) or {}).get('message_direction') == message.get('message_direction')):
            return False
    if len(matches) != 1:
        return False if pending else None
    target = matches[0]
    allocation = 'account_allocations' if sent else 'counterparty_account_allocations'
    product = _amend_product_for_side(product, field, target, message, profile)
    if not product or len(target['fields'].get(allocation) or []) > 1:
        issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
        return False
    changes = {field: product}
    if clearing:
        changes['settlement_raw'] = clearing
    return target, changes


def _deal_product_instruction(state, message, line):
    """返回 (目标成交、产品归属、新值)。无产品修改指令则不干预询价及普通分配。"""
    if not state.get('deals') or not line or len(line) > 260:
        return None
    text = strip_broker_decor(norm_spot_text(line)).strip(' \t，,。!！~～')
    text = re.sub(r'^(?:更正|修改|修正)[，,：:\s]+(?=.*(?:改|换|更正))', '', text)
    text = re.sub(r'[\s,，]*(?:谢谢|辛苦了?|麻烦了|多谢|劳驾)(?:啦|哈|啊)?$', '', text)
    if re.match(rf'^(?:把)?(?:改|更正|修改|更改)?{_CP_LABEL}(?!方|的?\s*(?:产品|账户|户名))', text):
        return None
    change = _PRODUCT_CHANGE_RE.search(text)
    if change and re.fullmatch(r'(?:这笔|那笔|该笔|这张单)?(?:本方|对方|我方|你方|贵方)', text[:change.start()].strip()):
        # 省略“产品”时仍要有新户名依据。用原名的原文跨度交给 ES，不修改消息。
        if _amend_product_name(text[change.end():].strip(), extract_identity_profile(message,state)):
            text = text[:change.start()] + '产品' + text[change.start():]
            change = _PRODUCT_CHANGE_RE.search(text)
    label = _PRODUCT_LABEL_RE.search(text)
    ref = _build_reference_context(state, message)
    quoted = bool(ref['has_reference'] or message.get('target_quote_id'))
    pending = _deal_by_id(state, state.get('pending_deal_amend_id'))
    if not (change or quoted or pending):
        return None
    profile = extract_identity_profile(message, state)
    if change:
        left, value = text[:change.start()].rstrip(), text[change.end():].lstrip(' ，,：:')
        if label and label.start() >= change.end():
            # 指令在最前面时，券码或“上一笔”仍然是定位条件。若已写“改为”，右边整体是新值。
            if change[0][-1] not in '为成到至':
                left += text[change.end():label.start()]
                value = text[label.end():]
            else:
                label = _PRODUCT_LABEL_RE.search(left)
    else:
        if not label and not _amend_product_name(text, profile):
            return None
        left, value = (text[:label.start()], text[label.end():]) if label else ('', text)
    if label and label[0] in left:
        if left.endswith(label[0]) or not left[:label.start()] or re.match(r'^(?:由|从)', left[label.end():]):
            left = left[:label.start()] + left[label.end():]
        else:
            label = None
    asserted = bool(change or re.match(r'^\s*(?:[：:]|是|为|用)', value))
    left = re.sub(r'^(?:老板|麻烦|请|帮我|把|将|刚刚|刚才|这笔|那笔|成交单?|的|由|从|[,，:：\s])+', '', left)
    left = re.sub(r'(?:这笔|那笔|成交单?|的|[,，:：\s])+$', '', left)
    value = re.sub(r'^(?:一下|下|为|成|至|到|是|用|改为|改成|[,，:：\s])+', '', value).strip(' ，,。!！')
    if value.startswith('【') and value.endswith('】'):
        value = value[1:-1].strip()
    side = (label['side'] or label['party']) if label else None
    candidates = _reply_deals(state, message) if quoted else (
        [pending] if pending else _implicit_amend_candidates(state, message, left)
    )
    if not _amend_product_name(value, profile):
        if not label:
            return None
        # 引用只定位成交。“产品是/产品名：”仅是标签；新值须能识别为实际户名、产品或明确交易主体。
        named_party = value in (profile.get('org_aliases') or ()) or _NAMED_TRADE_PARTY.fullmatch(value)
        if not (asserted and (not value or named_party)):
            return None, None, None
    if not change and value and not label and not candidates:
        return None
    if not quoted and not pending and not left and any(
            not _is_focus_closed(state, i) for i in _active_inquiries(state)) and '成交' not in text:
        return None
    if left and not _PREVIOUS_TRADE_RE.fullmatch(left):
        ordinal = re.fullmatch(r'第([一二三四五六七八九]|\d{1,2})(?:笔|条|单|只)', left)
        if ordinal and candidates:
            pos = int(ordinal[1]) if ordinal[1].isdigit() else '一二三四五六七八九'.index(ordinal[1]) + 1
            if not quoted:
                candidates = [d for d in candidates if d.get('source_message_id') == candidates[-1].get('source_message_id')]
            candidates = candidates[pos - 1:pos] if pos > 0 else []
        else:
            matched = []
            for d in candidates:
                f = d['fields']
                if left in (f.get('our_account_raw'), f.get('counterparty_account_raw'), f.get('buyer_raw'), f.get('seller_raw')):
                    matched.append(d)
                elif left in (f.get('bond_code'), f.get('bond_name'), d.get('deal_id')) or (
                        f.get('bond_code') and left.upper() == str(f['bond_code']) + '.' + str(f.get('market') or '')):
                    matched.append(d)
            candidates = matched
    if not label and not left and not (quoted or pending or '成交' in text):
        # “改某机构”保留原有对手修改语义，只有已写明产品的单据才支持省略字段名。
        candidates = [d for d in candidates if (d.get('fields') or {}).get('our_account_raw')]
        if not candidates:
            return None
    if len(candidates) != 1 or _AMEND_REFUSAL.search(text) or _PRODUCT_AMEND_NON_ASSERTIVE.search(text):
        return None, None, None
    deal = candidates[0]
    f = deal['fields']
    if not side and left and left in (f.get('counterparty_name'), f.get('counterparty_account_raw')):
        side = '对手'
    mine = spot_product_owner(side, message.get('message_direction'), f.get('our_direction')) if side else True
    if mine is None:
        return None, None, None
    role = 'our_account_raw' if mine else 'counterparty_account_raw'
    if pending and not side and not quoted:
        role = state.get('pending_deal_product_role') or role
    if value:
        value = _amend_product_for_side(value, role, deal, message, profile)
        if not value:
            return None, None, None
    if ((role == 'our_account_raw' and len(f.get('account_allocations') or []) > 1)
            or (role == 'counterparty_account_raw' and len(f.get('counterparty_account_allocations') or []) > 1)):
        return None, None, None
    if not value and change and label:
        return deal, role, None
    if (not re.fullmatch(r'[\u4e00-\u9fffA-Za-z0-9()（）·_\-]{2,100}', value)
            or not re.search(r'[\u4e00-\u9fffA-Za-z]', value)
            or re.search(r'清算|报价|交割|收益率|净价|全价|行权|到期|成交|改量|金额|面值|数量|买入|卖出|\d+(?:亿元?|万元?|kw|k)$', value, re.I)
            or _PRODUCT_CHANGE_RE.search(value) or value.lower() in _CP_RENAME_REJECT):
        return None, None, None
    return deal, role, value


def _product_change_terms(state, message, text):
    """同一句改产品和量、清算、行权或明确引用时的价格时，先校验同一目标，再一次写入。"""
    extra = {}
    has_ref_deal = _has_explicit_live_deal_ref(state, message) is not None
    if _PRODUCT_LABEL_RE.search(text) and _PRODUCT_CHANGE_RE.search(text):
        keep = []
        for part in re.split(r'(?<!\d)[,，]|[,，](?!\d)|[;；]', text):
            part = part.strip()
            if not part:
                continue
            amount = re.fullmatch(
                r'(?:(?:成交)?(?:数)?(?:量|面额|面值|金额)\s*(?:改|修改|更改|更正|调整|变更)|(?:改|修改|更改|更正|调整|变更)(?:成交)?(?:数)?(?:量|面额|面值|金额))(?:为|成|到|至)?\s*(.+)',
                part,
            )
            settlement = _SETTLE_AMEND_RE.fullmatch(part)
            exercise = re.fullmatch(r'(?:行权|到期)?(?:改|修改|更改|更正|调整)(?:为|成)?(行权|到期)', part)
            price_edit = _parse_explicit_price_amend(part)
            if amount and _amends_deal_volume(part):
                key = 'volume_wan'
                val, parts = parse_amount_expression(amount[1], domain='spot')
                if val and len(parts) > 1:
                    extra['volume_parts_wan'] = parts
            elif settlement:
                key, val = 'settlement_raw', settlement[1] or settlement[2]
                if not resolve_delivery_date(val, message.get('message_time')):
                    val = None
            elif exercise:
                key, val = 'exercise_flag', exercise[1]
            elif price_edit is not None:
                if not has_ref_deal:
                    return None, None, None, {}
                key, val = price_edit
                extra['_allow_price_amend'] = True
            elif _LOCKED_DEAL_FIELD_AMEND_RE.search(part) and not _PRODUCT_LABEL_RE.search(part):
                # 含锁定项（方向/债券/无引用改价）的混合改单整体原子拒绝，绝不部分落账
                return None, None, None, {}
            else:
                keep.append(part)
                continue
            if not val or key in extra:
                return None, None, None, {}
            extra[key] = val
        if len(keep) > 1 and all(_PRODUCT_LABEL_RE.search(s) and _PRODUCT_CHANGE_RE.search(s) for s in keep):
            # 双方户名分别校验角色与目标，不能把两张单的修改串到同一编号。
            parsed = [_deal_product_instruction(state, message, s) for s in keep]
            if (len(parsed) != 2 or not all(x and x[0] and x[2] for x in parsed)
                    or parsed[0][0] is not parsed[1][0] or parsed[0][1] == parsed[1][1]):
                return None, None, None, {}
            extra[parsed[1][1]] = parsed[1][2]
            keep = keep[:1]
        if extra:
            text = ','.join(keep)
    action = _deal_product_instruction(state, message, text)
    if not action:
        return None
    deal, role, value = action
    if extra and (not deal or not value or (
        'volume_wan' in extra and not _valid_trade_size(extra['volume_wan'])
    )):
        return None, None, None, {}
    return deal, role, value, extra


def _consume_strict_deal_amend_utterance(
    state: dict,
    message: dict,
    line: str,
    *,
    amendment_results: list[dict],
    deal_results: list[dict] | None,
    current_items: list[dict],
    intents: list[str],
    attribution_records: list[tuple[str, str]],
    seg_rec,
    issues: list[dict],
    gate_reasons: list[str],
    original_line: str = '',
) -> bool:
    """处理明确的改量、改清算、改户。约定号用于限定成交，不作为价格或数量。"""
    text = (line or '').strip()
    if _AMEND_REFUSAL.search(text) or CONDITIONAL_RE.search(text):
        return False
    agreement = list(_TICKET_AGREEMENT.finditer(text))
    previous = _PREVIOUS_TERMS.match(text)
    changes_terms = previous and not _PRODUCT_LABEL_RE.search(text) and (
        (_PRODUCT_CHANGE_RE.search(text) and re.search(
            r'量|面值|金额|清算|交割|价格|价|收益率|方向|债券|券码|买入|卖出|bid|ofr|offer|\d', text, re.I))
        or _TRADE_PRICE_MOVE.search(text[previous.end():])
    )
    if (agreement and (_PRODUCT_CHANGE_RE.search(text) or _PRODUCT_LABEL_RE.search(text))) or changes_terms:
        # 逗号后的「可以吗」「如果同意」仍约束前面的改量。只核验原行，独立的下一行单据照常判断。
        evidence = original_line or text
        if (_PRODUCT_AMEND_NON_ASSERTIVE.search(evidence) or QUESTION_MARKER_RE.search(evidence)
                or CONDITIONAL_RE.search(evidence) or _AMEND_REFUSAL.search(evidence)):
            gate_reasons.append('HOLD_CHAT')
            return True
        matches = _implicit_amend_candidates(state, message, text)
        if agreement:
            matches = [d for d in matches if d['fields'].get('agreement_no') == agreement[0][1].upper()]
        if len(agreement) > 1 or len(matches) != 1:
            issues.append({'message_id': message['message_id'], 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
            gate_reasons.append('DEAL_LOCKED')
            return True
        target = matches[0]
        message = dict(message, target_quote_id=target['deal_id'])
        text = _AGREEMENT_CLAUSE_RE.sub('', text).strip(' \t,，:：;；。')
        if not _PRODUCT_LABEL_RE.search(text):
            if previous:
                text = _PREVIOUS_TERMS.sub('', text, count=1)
                if _NON_DEAL_CHANGE.search(text):
                    gate_reasons.append('HOLD_CHAT')
                    return True
            amount = re.fullmatch(
                r'(?:把|将)?(?:这笔|该笔|本笔)?(?:的)?\s*(?:(?:成交)?(?:数)?(?:量|面值|金额)\s*(?:改|更正|调整|变更|修改|更改)|改(?:成交)?(?:数)?(?:量|面值|金额))'
                r'(?:一下|下)?(?:为|成|到|至)?\s*(.+)', text,
            )
            bare_amount = None if amount else re.fullmatch(
                r'(?:把|将)?(?:这笔|该笔|本笔)?\s*(?:改|更正|调整|变更|修改|更改)(?:一下|下)?(?:为|成|到|至)\s*(.+)', text,
            )
            settle = _SETTLE_AMEND_RE.fullmatch(text)
            if amount:
                quantity = parse_single_volume(amount[1])
            elif bare_amount and _EXPLICIT_VOL_UNIT_RE.search(bare_amount[1]):
                quantity = parse_single_volume(bare_amount[1])
            else:
                quantity = None
            clearing = (settle[1] or settle[2]) if settle else None
            if not ((quantity and _valid_trade_size(quantity))
                    or (clearing and resolve_delivery_date(clearing, message.get('message_time')))):
                issues.append({'message_id': message['message_id'], 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
                gate_reasons.append('DEAL_LOCKED')
                return True
            if _apply_deal_amendment(
                state, target, message, amendment_results, volume_wan=quantity, settlement_raw=clearing,
                attribution_level='L2_REPLY_REFERENCE',
            ):
                if deal_results is not None:
                    deal_results.append(copy.deepcopy(target))
                current_items.append(copy.deepcopy(target))
                if 'DEAL_AMEND' not in intents:
                    intents.append('DEAL_AMEND')
                attribution_records.append(('L2_REPLY_REFERENCE', '按指定约定号修改成交' if agreement else '按明确指向的上一笔成交修改'))
            return True
    if (state.get('deals') and _PRODUCT_LABEL_RE.search(text)
            and _PRODUCT_AMEND_NON_ASSERTIVE.search(text)
            and (message.get('reply_to_message_id') or message.get('target_quote_id') or _PRODUCT_CHANGE_RE.search(text))):
        gate_reasons.append('HOLD_CHAT')
        if seg_rec is not None:
            seg_rec.speech_act = 'HOLD_CHAT'
        return True
    # 买方/卖方后面的「机构」不能被当成产品户。改机构即使同时有活动询价也必须留痕。
    rename_text = text.strip(' ，,。!！')
    if not _CP_RENAME_RE.fullmatch(rename_text):
        rename_text = _AMEND_TRADE_PREFIX.sub('', rename_text)
    role_change = re.match(r'^(?:把)?(?:改|更改|更正)?(买入?|卖出?)方机构', rename_text)
    renamed = _CP_RENAME_RE.match(rename_text)
    action = None if renamed and role_change else _product_change_terms(state, message, text)
    if action:
        target, role, value, changes = action
        if target is None:
            gate_reasons.append('DEAL_LOCKED')
            issues.append({'message_id': message['message_id'], 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
            attribution_records.append(('UNRESOLVED', '成交产品修改须明确唯一成交、账户归属和新产品名'))
            return True
        if value is None:
            state['pending_deal_amend_id'] = target['deal_id']
            state['pending_deal_product_role'] = role
        else:
            changes[role] = value
            product_fields = {k for k in ('our_account_raw','counterparty_account_raw') if k in changes}
            evidence = _deal_products(message, changes, target, issues)
            if not product_fields.issubset(changes):
                gate_reasons.append('DEAL_LOCKED')
                return True
            allow_price = bool(changes.pop('_allow_price_amend', False))
            if _apply_deal_amendment(
                state, target, message, amendment_results,
                attribution_level='L2_REPLY_REFERENCE', product_evidence=evidence,
                allow_price_amend=allow_price, **changes,
            ):
                if deal_results is not None:
                    deal_results.append(copy.deepcopy(target))
                current_items.append(copy.deepcopy(target))
        if 'DEAL_AMEND' not in intents:
            intents.append('DEAL_AMEND')
        attribution_records.append(('L2_REPLY_REFERENCE', f"明确指定成交 {target['deal_id']} 的产品修改"))
        if seg_rec is not None:
            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            seg_rec.target_refs.append(target['deal_id'])
            if value:
                seg_rec.written_fields.extend(changes)
        return True
    if _DEAL_AMEND_ARM_RE.search(text) and not _amends_deal_volume(text):
        target = _unique_amend_deal(state, message)
        if target is None:
            return False
        state['pending_deal_amend_id'] = target.get('deal_id')
        state.pop('pending_deal_product_role', None)
        if 'DEAL_AMEND' not in intents:
            intents.append('DEAL_AMEND')
        attribution_records.append(('L2_REPLY_REFERENCE', f"声明修改成交 {target.get('deal_id')}，尚未改债券、价格和方向"))
        if seg_rec is not None:
            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            seg_rec.target_refs.append(target.get('deal_id'))
        return True
    if not renamed:
        ref_deal = _has_explicit_live_deal_ref(state, message)
        parts_multi = [p.strip() for p in re.split(r'(?<!\d)[,，]|[,，](?!\d)|[;；]', text) if p.strip()]
        if len(parts_multi) >= 2:
            parsed_multi, allow_multi_price, all_parsed = {}, False, True
            has_amend_part = any(_LOCKED_DEAL_FIELD_AMEND_RE.search(p) for p in parts_multi)
            for p in parts_multi:
                pm_amt = re.fullmatch(
                    r'(?:把|将)?(?:(?:成交)?(?:数)?(?:量|面额|面值|金额)\s*(?:改|修改|更改|更正|调整|变更)|(?:改|修改|更改|更正|调整|变更)(?:成交)?(?:数)?(?:量|面额|面值|金额))(?:为|成|到|至)?\s*(.+)',
                    p,
                )
                pm_set = _SETTLE_AMEND_RE.fullmatch(p)
                pm_ex = re.fullmatch(r'(?:把|将)?(?:行权|到期)?(?:改|修改|更改|更正|调整)(?:为|成)?(行权|到期)', p)
                pm_px = _parse_explicit_price_amend(p)
                if pm_amt and _amends_deal_volume(p):
                    has_amend_part = True
                    qv, qparts = parse_amount_expression(pm_amt[1], domain='spot')
                    if not qv or not _valid_trade_size(qv) or 'volume_wan' in parsed_multi:
                        all_parsed = False
                        break
                    parsed_multi['volume_wan'] = qv
                    if len(qparts) > 1:
                        parsed_multi['volume_parts_wan'] = qparts
                elif pm_set:
                    has_amend_part = True
                    sv = pm_set[1] or pm_set[2]
                    if not sv or not resolve_delivery_date(sv, message.get('message_time')) or 'settlement_raw' in parsed_multi:
                        all_parsed = False
                        break
                    parsed_multi['settlement_raw'] = sv
                elif pm_ex:
                    has_amend_part = True
                    if 'exercise_flag' in parsed_multi:
                        all_parsed = False
                        break
                    parsed_multi['exercise_flag'] = pm_ex[1]
                elif pm_px is not None:
                    has_amend_part = True
                    if pm_px[0] in parsed_multi:
                        all_parsed = False
                        break
                    parsed_multi[pm_px[0]], allow_multi_price = pm_px[1], True
                else:
                    all_parsed = False
                    break
            multi_ok = bool(all_parsed and parsed_multi and (not allow_multi_price or ref_deal is not None))
            multi_reject = (not multi_ok) and (
                (all_parsed and parsed_multi)
                or (has_amend_part and any(_LOCKED_DEAL_FIELD_AMEND_RE.search(p) or _SETTLE_AMEND_RE.fullmatch(p) for p in parts_multi))
            )
            if multi_ok or multi_reject:
                locked_target = ref_deal or _unique_amend_deal(state, message)
                if locked_target is not None:
                    evidence = original_line or text
                    if (_PRODUCT_AMEND_NON_ASSERTIVE.search(evidence) or QUESTION_MARKER_RE.search(evidence)
                            or CONDITIONAL_RE.search(evidence) or _AMEND_REFUSAL.search(evidence)):
                        gate_reasons.append('HOLD_CHAT')
                        return True
                    if multi_ok:
                        if _apply_deal_amendment(
                            state, locked_target, message, amendment_results,
                            attribution_level='L2_REPLY_REFERENCE', allow_price_amend=allow_multi_price, **parsed_multi,
                        ):
                            if deal_results is not None:
                                deal_results.append(copy.deepcopy(locked_target))
                            current_items.append(copy.deepcopy(locked_target))
                        if 'DEAL_AMEND' not in intents:
                            intents.append('DEAL_AMEND')
                        attribution_records.append(('L2_REPLY_REFERENCE', f"原子修改成交 {locked_target.get('deal_id')}"))
                        if seg_rec is not None:
                            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                            seg_rec.target_refs.append(locked_target.get('deal_id'))
                            seg_rec.written_fields.extend(k for k in parsed_multi if k != 'volume_parts_wan')
                        return True
                    gate_reasons.append('DEAL_LOCKED')
                    if 'CHAT' not in intents:
                        intents.append('CHAT')
                    attribution_records.append(('DEAL_LOCKED', f"多字段改成交含锁定项或非法值，整体拒绝，成交 {locked_target.get('deal_id')} 未变更"))
                    if seg_rec is not None:
                        seg_rec.speech_act = 'HOLD_CHAT'
                        seg_rec.target_refs.append(locked_target.get('deal_id'))
                    return True
        settle_m = _SETTLE_AMEND_RE.fullmatch(text)
        if not settle_m:
            if (_LOCKED_DEAL_FIELD_AMEND_RE.search(text)
                    and not _PRODUCT_LABEL_RE.search(text)
                    and not _NEW_INQUIRY_VOLUME_RE.search(text)):
                locked_target = ref_deal or _unique_amend_deal(state, message)
                if locked_target is not None:
                    evidence = original_line or text
                    if (_PRODUCT_AMEND_NON_ASSERTIVE.search(evidence) or QUESTION_MARKER_RE.search(evidence)
                            or CONDITIONAL_RE.search(evidence) or _AMEND_REFUSAL.search(evidence)):
                        gate_reasons.append('HOLD_CHAT')
                        return True
                    single_price = _parse_explicit_price_amend(text) if ref_deal is locked_target else None
                    if single_price is not None:
                        p_key, p_val = single_price
                        amended = _apply_deal_amendment(
                            state,
                            locked_target,
                            message,
                            amendment_results,
                            attribution_level='L2_REPLY_REFERENCE',
                            allow_price_amend=True,
                            **{p_key: p_val},
                        )
                        if amended and deal_results is not None:
                            deal_results.append(copy.deepcopy(locked_target))
                        current_items.append(copy.deepcopy(locked_target))
                        if 'DEAL_AMEND' not in intents:
                            intents.append('DEAL_AMEND')
                        attribution_records.append(
                            ('L2_REPLY_REFERENCE', f"按明确成交单引用修改成交 {locked_target.get('deal_id')} 价格为 {p_val}")
                        )
                        if seg_rec is not None:
                            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                            seg_rec.target_refs.append(locked_target.get('deal_id'))
                            seg_rec.written_fields.append(p_key)
                        return True
                    gate_reasons.append('DEAL_LOCKED')
                    if 'CHAT' not in intents:
                        intents.append('CHAT')
                    attribution_records.append(
                        ('DEAL_LOCKED', f"成交 {locked_target.get('deal_id')} 的债券、价格（无引用时）、交易方向不可修改")
                    )
                    if seg_rec is not None:
                        seg_rec.speech_act = 'HOLD_CHAT'
                        seg_rec.target_refs.append(locked_target.get('deal_id'))
                    return True
            return False
        new_settle = (settle_m.group(1) or settle_m.group(2) or '').strip(' ：:，,。')
        if not new_settle or not re.search(r'\d|今|明|后', new_settle):
            return False
        target = _unique_amend_deal(state, message)
        if target is None:
            return False
        if not resolve_delivery_date(new_settle, message.get('message_time')):
            # 只接单独且完整的清算词。未通过整句校验的其他操作不能成为清算字段尾注。
            issues.append({'message_id':message['message_id'],'code':'DEAL_AMEND_TARGET_CONFLICT'})
            gate_reasons.append('DEAL_LOCKED')
            intents.append('CHAT')
            return True
        amended = _apply_deal_amendment(
            state,
            target,
            message,
            amendment_results,
            volume_wan=None,
            settlement_raw=new_settle,
            exercise_flag=None,
            counterparty_name=None,
            attribution_level='L2_REPLY_REFERENCE',
        )
        if amended and deal_results is not None:
            deal_results.append(copy.deepcopy(target))
        current_items.append(copy.deepcopy(target))
        if 'DEAL_AMEND' not in intents:
            intents.append('DEAL_AMEND')
        attribution_records.append(('L2_REPLY_REFERENCE', f"按明确改口修改成交 {target.get('deal_id')} 的清算为 {new_settle}" + ('' if amended else '（与原值相同）')))
        if seg_rec is not None:
            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            seg_rec.target_refs.append(target.get('deal_id'))
            seg_rec.written_fields.append('settlement_raw')
        return True
    name = (renamed.group(1) or renamed.group(2) or '').strip(' ：:，,。')
    if not name or name.lower() in _CP_RENAME_REJECT or not re.search(r'[A-Za-z\u4e00-\u9fff]', name):
        return False
    target = _unique_amend_deal(state, message)
    if target is None and _PREVIOUS_TRADE_RE.search(text) and not (
            _build_reference_context(state, message)['has_reference'] or message.get('target_quote_id')):
        previous = _implicit_amend_candidates(state, message, text)
        if len(previous) == 1:
            target = previous[0]
    if target is None:
        if _live_deals(state) and re.search(_CP_LABEL, rename_text):
            gate_reasons.append('DEAL_LOCKED')
            issues.append({'message_id': message['message_id'], 'code': 'DEAL_COUNTERPARTY_CONFLICT',
                           'reason': '不能修改交易机构，未定位到唯一成交'})
            return True
        return False
    current = target['fields']
    session_org = _dialog_institution(message)
    if (not re.fullmatch(r'[\u4e00-\u9fffA-Za-z0-9（）()·.&_\-]{2,100}',name)
            or re.search(r'清算|交割|产品户|数量|金额|收益率|净价|全价|(?:改|调整|更正|更改|换)(?:量|为|成|到)|[0-9](?:万|亿)',name)):
        # 只有单独的机构名称能补全联系人占位。后续改量、改价等语句不能拼入机构槽。
        issues.append({'message_id':message['message_id'],'code':'DEAL_AMEND_TARGET_CONFLICT'})
        gate_reasons.append('DEAL_LOCKED')
        intents.append('CHAT')
        return True
    if (not role_change and current.get('counterparty_from_session')
            and _counterparty_names_compatible(session_org, _norm_cp_name(name))):
        # 会话兜底值可能只是联系人姓名。首个明确机构可以补齐来源，不能覆盖已确定的机构。
        if _apply_deal_amendment(
            state, target, message, amendment_results, counterparty_name=name,
            attribution_level='L2_REPLY_REFERENCE',
        ):
            if deal_results is not None:
                deal_results.append(copy.deepcopy(target))
            current_items.append(copy.deepcopy(target))
            if 'DEAL_AMEND' not in intents:
                intents.append('DEAL_AMEND')
            attribution_records.append(('L2_REPLY_REFERENCE', '将会话占位补齐为明确的交易对手机构'))
        return True
    # 已有会话的交易机构固定。对手产品换户走上方按角色定位的产品修改入口。
    gate_reasons.append('DEAL_LOCKED')
    if _norm_cp_name(name) != _norm_cp_name(target['fields'].get('counterparty_name')):
        issues.append({'message_id': message['message_id'], 'code': 'DEAL_COUNTERPARTY_CONFLICT',
                       'target_ref': target['deal_id'], 'reason': '同一会话不能修改交易对手机构'})
    attribution_records.append(('UNRESOLVED', '保留原交易对手机构'))
    return True


def _party_after_account_change(fields, party, account, value, previous=None, current=None):
    """买卖方留原文户名。产品列独立使用标准名，机构和历史凭证不随之重写。"""
    raw = fields.get(party)
    old = fields.get(account)
    shown = _account_mention(value, (current or {}).get(account))
    prior = _account_mention(old, (previous or {}).get(account))
    if not raw or raw in ('【】', '待定', '待补') or raw in (old, prior):
        return shown
    # 只替换完整尾部户名。前缀机构也可能包含同样的简称。
    for token in (prior, old):
        if not token:
            continue
        pos = raw.rfind(token)
        if pos >= 0 and raw[pos + len(token):].strip() in ('', ')', '）', '】'):
            return raw[:pos] + shown + raw[pos + len(token):]
    return raw


def _apply_deal_amendment(
    state: dict,
    deal: dict,
    message: dict,
    amendment_results: list[dict],
    *,
    volume_wan: float | None = None,
    settlement_raw: str | None = None,
    exercise_flag: str | None = None,
    counterparty_name: str | None = None,
    attribution_level: str,
    seller_raw: str | None = None,
    buyer_raw: str | None = None,
    our_account_raw: str | None = None,
    counterparty_account_raw: str | None = None,
    agreement_no: str | None = None,
    confirmation_ticket: dict | None = None,
    product_evidence: dict | None = None,
    volume_parts_wan: list | None = None,
    yield_pct: float | None = None,
    net_price: float | None = None,
    full_price: float | None = None,
    allow_price_amend: bool = False,
) -> bool:
    """只在已经授权的改成交上动用。债券、交易方向始终保持原值；价格仅在明确引用成交单改价时放行。"""
    if not _deal_on_message_day(state, deal, message) and _reply_targets_deal(state, message) is not deal:
        return False
    state.pop('pending_deal_amend_id', None)
    state.pop('pending_deal_product_role', None)
    if volume_wan is not None and not _valid_trade_size(volume_wan):
        return False
    before = copy.deepcopy(deal.get('fields') or {})
    if agreement_no and before.get('agreement_no') not in (None, '', agreement_no):
        return False
    if counterparty_name and _opposite_institution_conflict(before, {
        'counterparty_name': counterparty_name, 'counterparty_account_raw': counterparty_account_raw,
    }, message):
        return False
    fields = deal.setdefault('fields', {})
    if agreement_no and not fields.get('agreement_no'):
        fields['agreement_no'] = agreement_no
    if volume_wan is not None:
        fields['volume_wan'] = volume_wan
        vol_changed = not _num_close(volume_wan, before.get('volume_wan'))
        if vol_changed or volume_parts_wan:
            _set_size_parts(fields, volume_parts_wan)
        for alloc_key in ('account_allocations', 'counterparty_account_allocations'):
            allocations = fields.get(alloc_key) or []
            if len(allocations) == 1 and _num_close(allocations[0].get('volume_wan'), before.get('volume_wan')):
                allocations[0]['volume_wan'] = volume_wan
            elif allocations and vol_changed:
                if alloc_key == 'account_allocations':
                    fields[alloc_key] = []
                else:
                    fields.pop(alloc_key, None)
        if vol_changed:
            fields.pop('unassigned_account_allocations', None)
    # 同一张回执重发不重算相对日期，只有明确改清算时才重新以本轮发言日为基准。
    if settlement_raw and (settlement_raw != before.get('settlement_raw') or confirmation_ticket is None):
        old_sk = _norm_settlement_key(before.get('settlement_raw'), _deal_message_time(state, deal) or message.get('message_time'))
        new_sk = _norm_settlement_key(settlement_raw, message.get('message_time'))
        delivery = (resolve_delivery_date(settlement_raw, message.get('message_time')) or {}).get('delivery_date')
        same_settle = bool(delivery == before.get('delivery_date') and (
            settlement_raw == before.get('settlement_raw')
            or old_sk and new_sk and old_sk == new_sk and old_sk[0] is not None and old_sk[1] is not None
        ))
        if not same_settle:
            fields['settlement_raw'] = settlement_raw
            fields['clearing_time'] = settlement_raw
            enrich_delivery_date_fields(fields, message.get('message_time'))
    if exercise_flag and exercise_flag != before.get('exercise_flag'):
        fields['exercise_flag'] = exercise_flag
        fields['exercise_type'] = exercise_flag
        fields['is_exercise'] = True if exercise_flag == '行权' else (False if exercise_flag == '到期' else None)
    if seller_raw:
        fields['seller_raw'] = seller_raw
    if buyer_raw:
        fields['buyer_raw'] = buyer_raw
    side = fields.get('our_direction')
    if our_account_raw:
        fields['our_account_raw'] = our_account_raw
        if side in ('bid', 'ofr') and not (buyer_raw if side == 'bid' else seller_raw):
            party = 'buyer_raw' if side == 'bid' else 'seller_raw'
            fields[party] = _party_after_account_change(
                before, party, 'our_account_raw', our_account_raw, deal.get('product_evidence'), product_evidence,
            )
        if fields.get('account_allocations') and before.get('our_account_raw') != our_account_raw:
            fields['account_allocations'] = [{'account': our_account_raw, 'volume_wan': fields.get('volume_wan')}]
            fields['account_allocation_message_id'] = message['message_id']
    if counterparty_name and not counterparty_account_raw:
        counterparty_account_raw = _ticket_product(counterparty_name, extract_identity_profile(message, state))
    if counterparty_account_raw:
        fields['counterparty_account_raw'] = counterparty_account_raw
        # 只改户名时保留机构及其来源。口头单的会话占位仍允许后续回执明确机构。
        if side in ('bid', 'ofr') and not (seller_raw if side == 'bid' else buyer_raw):
            party = 'seller_raw' if side == 'bid' else 'buyer_raw'
            fields[party] = _party_after_account_change(
                before, party, 'counterparty_account_raw', counterparty_account_raw, deal.get('product_evidence'), product_evidence,
            )
        if fields.get('counterparty_account_allocations') and before.get('counterparty_account_raw') != counterparty_account_raw:
            fields['counterparty_account_allocations'] = [{'account': counterparty_account_raw, 'volume_wan': fields.get('volume_wan')}]
    elif counterparty_name and counterparty_name != before.get('counterparty_name'):
        fields.pop('counterparty_account_raw', None)
        fields.pop('counterparty_account_allocations', None)
    if counterparty_name:
        fields['counterparty_name'] = counterparty_name
        if before.get('counterparty_from_session') or before.get('counterparty_name') != counterparty_name:
            fields['counterparty_from_session'] = False
        if not seller_raw and not buyer_raw and not counterparty_account_raw:
            our_dir = fields.get('our_direction')
            if our_dir == 'bid':
                fields['seller_raw'] = counterparty_name
            elif our_dir == 'ofr':
                fields['buyer_raw'] = counterparty_name
    if allow_price_amend:
        if yield_pct is not None and 0.3 <= float(yield_pct) <= 15.0:
            fields['yield_pct'] = float(yield_pct)
        if net_price is not None and 10.0 <= float(net_price) <= 500.0:
            fields['net_price'] = float(net_price)
        if full_price is not None and 10.0 <= float(full_price) <= 500.0:
            fields['full_price'] = float(full_price)
        if any(v is not None for v in (yield_pct, net_price, full_price)):
            pf_new, _pv_new, pdisp_new = format_deal_price_display(
                fields.get('yield_pct'),
                net_price=fields.get('net_price'),
                full_price=fields.get('full_price'),
            )
            fields['price_form'] = pf_new
            fields['price_display'] = pdisp_new
    allowed_keys = (
        _DEAL_AMEND_KEYS | {'yield_pct', 'net_price', 'full_price', 'price_form', 'price_display'}
        if allow_price_amend
        else _DEAL_AMEND_KEYS
    )
    for key, value in before.items():
        if key not in allowed_keys:
            fields[key] = copy.deepcopy(value)
    changed = any(fields.get(key) != before.get(key) for key in allowed_keys)
    # 同级回单不再推进确认链，但仍可依据一致的同型价格补齐其他空缺价型。
    # 与清算、产品等合成一次修订，封存时再按原始价格核验，绝不开放通用改价。
    if (confirmation_ticket and confirmation_ticket.get('our_direction') in ('bid', 'ofr')
            and confirmation_ticket['our_direction'] == before.get('our_direction')
            and _num_close(before.get('volume_wan'), confirmation_ticket.get('volume_wan'))
            and _supplement_ticket_prices(fields, confirmation_ticket)):
        state.setdefault('_deal_confirm_allow', []).append(deal['deal_id'])
        changed = True
    if not changed:
        deal['fields'] = before
        return False
    if product_evidence:
        deal.setdefault('product_evidence', {}).update(product_evidence)
    deal['version'] = int(deal.get('version') or 1) + 1
    deal['updated_message_id'] = message.get('message_id')
    state.setdefault('_deal_amend_allow', []).append(deal.get('deal_id'))
    if allow_price_amend:
        state.setdefault('_deal_price_amend_allow', []).append(deal.get('deal_id'))
    _link_message_entity(state, message['message_id'], deal['deal_id'])
    inq = _restore_booked_inquiry(state, deal.get('inquiry_id'))
    if (counterparty_name and before.get('counterparty_from_session') and not fields.get('counterparty_from_session')
            and inq and inq['fields'].get('counterparty_institution_from_session')):
        # 原来仅有会话联系人，首次补齐这一方的真实机构，同步身份，不改原议价和产品户。
        inq['fields'].update(counterparty_institution_raw=counterparty_name,
                             counterparty_institution_from_session=False)
    # 成交后改户和清算只写成交版本，不反写原询价或生成一次询价变更。
    # 改量只变这一笔成交。询价结束时的量、成交前快照和其他单据不参与计算。
    old_v, new_v = before.get('volume_wan'), fields.get('volume_wan')
    if new_v is not None and not _num_close(old_v, new_v):
        deal['volume_revision_message_id'] = message['message_id']
        if inq is not None:
            if deal.get('reserved_volume_wan') is not None:
                deal['reserved_volume_wan'] = new_v
            elif (deal.get('credited_volume_wan') or
                  (deal.get('credited_volume_wan') is None and (deal.get('confirmation_stage') == 'broker_ticket'
                   or (deal.get('confirmation_stage') in ('oral_done','summary_ticket')
                       and inq['fields'].get('filled_volume_wan') and not inq.get('closed_deal_ids')
                       and _deal_for_inquiry(state, inq) is deal)))):
                deal['credited_volume_wan'] = new_v
            _sync_closed_size(inq, deal, message['message_id'])
    _record_amendment(
        state,
        amendment_results,
        target_type='deal',
        entity=deal,
        before_fields=before,
        after_fields=fields,
        attribution_level=attribution_level,
        raw_tokens={key: (fields.get(key), None) for key in ('our_account_raw', 'counterparty_account_raw')},
        message_id=str(message.get('message_id') or ''),
    )
    return True
