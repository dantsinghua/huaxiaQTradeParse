"""现券上下文引擎：现券编辑路由、整组集体指令与成交后户名分配。"""
from __future__ import annotations

from decimal import Decimal
import copy
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        ACCOUNT_KEYWORDS_RE, ACK_CTX_NEGATION_RE, BANK_SHORT_ALIASES, BATCH_TAKE_RE, BOND_CODE_FULL_RE,
        CONDITIONAL_RE, GENERIC_BOND_STEMS, NEW_BOND_NAME_RE, ORAL_DONE_RE, QUESTION_MARKER_RE,
        _ALLOC_REMAINDER_RE, _ALLOC_SEP_CHARS, _ALLOC_VOLUME_RE, _AMEND_REFUSAL, _BOND_IDENTITY_CHANGE,
        _COLLECTIVE_ACTION_RE, _COLLECTIVE_CANCEL_RE, _COLLECTIVE_DONE_RE, _COLLECTIVE_LEAD_ACK_RE,
        _COLLECTIVE_PARTIAL_RE, _COLLECTIVE_QTY_RE, _COLLECTIVE_SCOPE_RE, _COLLECTIVE_TAKE_RE, _EDIT_ORDINAL,
        _EXPLICIT_QUOTE_DIR_RE, _EXPLICIT_VOL_UNIT_RE, _NEW_TRADE_RE, _OFFER_PRICE_KEYS,
        _PRODUCT_AMEND_NON_ASSERTIVE, _PRODUCT_CHANGE_RE, _PRODUCT_LABEL_RE, _QUOTED_TAKE, _REFUSED_TERMS_RE,
        _SPOT_SIZE_EXPR, _SPOT_SIZE_ITEM, _TICKET_ADMIN_LINE, _TICKET_AGREEMENT, _TICKET_ALLOCATION_HEADING,
        _TICKET_ALLOCATION_LINE, _TICKET_NON_ACCOUNT, _bond_name_matches, _collective_count, _instrument_spans,
        _matches_anchor, _norm_bond_name_key, _norm_compare_text, _quantity_replacement, _set_size_parts,
        _strip_confirm_decor, classify_institution_tier, conversation_reference_issue,
        enrich_delivery_date_fields, extract_identity_profile, parse_single_volume, parse_volume_expr,
        resolve_delivery_date, resolve_shorthand_yield, split_code_market, spot_edit_program, spot_sized_action,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _align_accepted_price, _alloc_id, _bond_mention_starts, _build_bond_aliases,
        _business_date, _cancel_active_quote, _closed_quote_ids, _deal_by_id, _deal_chain, _deal_on_message_day,
        _dialog_signature, _enrich_inquiry_bid_ofr_highlight, _field_anchor_key, _inquiry_by_id,
        _inquiry_on_message_day, _is_focus_closed, _link_message_entity, _live_deals,
        _match_explicit_bonds_in_text, _message_epoch_hours, _num_close, _set_focus, _stamp_counter_market,
        _upsert_bond_anchor, _valid_trade_size,
    )
    from huaxia.spot_context.reference_ctx import (
        _ack_core, _is_consider_request, _is_pure_ack, _lot_is_referenced, _lot_reference_ids,
        _our_deal_word_direction, _quantity_view, _quote_reference_conflict, _reply_deals,
    )
    from huaxia.spot_context.inquiry_ops import _pending_batch, _record_amendment
    from huaxia.spot_context.quote_ops import (
        _active_echo_terms, _batch_take_targets, _blocked_price_leg, _can_supplement_exercise,
        _supplemented_offer_for_action, _take_quote_group,
    )
    from huaxia.spot_context.amend_ops import (
        _apply_deal_amendment, _deal_product_instruction, _deal_products, _implicit_amend_candidates,
    )
    from huaxia.spot_context.deal_ops import (
        _different_trade_sender, _emit_oral_done_deal, _withdraw_deal, _withdraw_matched_before_cancel,
    )

def _receipt_transcript(remainder, ticket, offset):
    """回单前的编号对话只作本笔过程证据。没有发言方、成交和应答，或另有券时保留原行。"""
    prefix = remainder[:offset]
    if ticket.get('confirmation_stage') != 'broker_ticket' or ')' not in prefix:
        return remainder
    start = offset
    named = done = ack = speaker = False
    for line in reversed(prefix.splitlines(keepends=True)):
        if not line.strip():
            start -= len(line)
            continue
        mark = re.match(r'^\s*\(?\d{1,3}\s*(本方|我方|对方|经纪商)?\)\s*[:：]?\s*', line)
        if not mark:
            break
        body = line[mark.end():].strip()
        names = list(_bond_name_matches(body, NEW_BOND_NAME_RE))
        codes = list(BOND_CODE_FULL_RE.finditer(body))
        if (len(names) > 1 or len(codes) > 1
                or any(m[1] != ticket.get('bond_code') or ticket.get('market') not in (None, m[2].upper()) for m in codes)
                or any(_norm_bond_name_key(m[0]) != _norm_bond_name_key(ticket.get('bond_name')) for m in names)):
            break
        named |= bool(names or codes)
        speaker |= bool(mark[1])
        done |= bool(ORAL_DONE_RE.fullmatch(body))
        ack |= _is_pure_ack(body)
        start -= len(line)
    if named and speaker and done and ack:
        return remainder[:start] + ' ' * (offset - start) + remainder[offset:]
    return remainder


def _receipt_details(remainder: str, tickets: list[dict], parties: set | None = None) -> tuple[str, list[dict]]:
    """只移除完整明细和联系资料。独立报价、改口、其他业务句仍走原路径。"""
    if not tickets or not remainder.strip():
        return remainder, []
    entries, kept = [], []
    current_party = None
    for line in remainder.splitlines():
        text = line.strip()
        heading = _TICKET_ALLOCATION_HEADING.fullmatch(text)
        if heading:
            current_party = heading['party'] or None
            if parties is not None and heading['party']:
                parties.add(heading['party'])
            continue
        if text and not _TICKET_NON_ACCOUNT.search(text):
            parts = list(_TICKET_ALLOCATION_LINE.finditer(text))
            if parts and not _TICKET_ALLOCATION_LINE.sub('', text).strip(' \t*＊、,，;；/。'):
                amounts = [parse_single_volume(part['amount'].replace(',', '')) for part in parts]
                if all(value and value > 0 for value in amounts):
                    for part, value in zip(parts, amounts):
                        item = {'account': part['account'].strip(), 'volume_wan': value}
                        if current_party:
                            item['_party'] = current_party
                        entries.append(item)
                    continue
        if (_TICKET_ADMIN_LINE.search(text)
                and not re.search(r'\d{6,9}\.(?:IB|SZ|SH)|bid|ofr|offer|买入|卖出|出给|成交|更正|修改|净价|全价', text, re.I)):
            continue
        kept.append(line)
    return '\n'.join(kept).strip(), entries


def _allocation_party_owner(party: str | None, direction: str | None) -> str | None:
    if not party or direction not in ('bid', 'ofr'):
        return None
    if party[0] in ('买', '卖'):
        return 'our' if direction == ('bid' if party[0] == '买' else 'ofr') else 'counterparty'
    return 'our' if party[0] in ('本', '我') else 'counterparty'


def _attach_receipt_allocations(state, message, entries, parties, deals, deal_results, message_items,
                                amendment_results, issues):
    """只绑定当轮唯一的成交。本方与对手方分户明细各自独立核对合计，待核分配单独保存。"""
    mid = message['message_id']
    links = state['message_quote_links'].get(mid, ())
    linked = [d for d in _live_deals(state) if d['deal_id'] in links]
    if len(deals) != 1 or len(linked) != 1:
        issues.append({'message_id': mid, 'code': 'DEAL_ALLOCATION_TARGET_UNRESOLVED',
                       'reason': '分配未能对应唯一成交，未修改其他交易'})
        return
    deal = linked[0]
    fields = deal['fields']
    profile = extract_identity_profile(message, state)
    direction = fields.get('our_direction')
    deal_vol = Decimal(str(fields.get('volume_wan') or 0))

    # 按章节标题或归属将本方/对方明细拆组，避免两边各 1 亿相加成 2 亿误报量冲突。
    groups: list[tuple[str | None, list[dict]]] = []
    if any(item.get('_party') for item in entries):
        by_owner: dict[str | None, list[dict]] = {}
        order: list[str | None] = []
        for item in entries:
            owner = _allocation_party_owner(item.get('_party'), direction)
            clean_item = {'account': item['account'], 'volume_wan': item['volume_wan']}
            if owner not in by_owner:
                by_owner[owner] = []
                order.append(owner)
            by_owner[owner].append(clean_item)
        groups = [(o, by_owner[o]) for o in order]
    else:
        clean_entries = [{'account': item['account'], 'volume_wan': item['volume_wan']} for item in entries]
        owners = {_allocation_party_owner(p, direction) for p in parties}
        owners.discard(None)
        if not owners and direction in ('bid', 'ofr') and len(clean_entries) >= 2:
            own_part = [e for e in clean_entries if classify_institution_tier(e['account'], profile) > 0]
            other_part = [e for e in clean_entries if classify_institution_tier(e['account'], profile) == 0]
            if (own_part and other_part
                    and sum(Decimal(str(e['volume_wan'])) for e in own_part) == deal_vol
                    and sum(Decimal(str(e['volume_wan'])) for e in other_part) == deal_vol):
                groups = [('our', own_part), ('counterparty', other_part)]
        if not groups:
            if not owners and all(classify_institution_tier(item['account'], profile) > 0 for item in clean_entries):
                owners.add('our')
            assigned = next(iter(owners)) if len(owners) == 1 and direction in ('bid', 'ofr') else None
            groups = [(assigned, clean_entries)]

    before = copy.deepcopy(fields)
    changed = False
    resolved_any = False
    for assigned, grp_entries in groups:
        amount = sum(Decimal(str(item['volume_wan'])) for item in grp_entries)
        names = list(dict.fromkeys(item['account'] for item in grp_entries))
        if assigned is None and all(classify_institution_tier(name, profile) > 0 for name in names) and direction in ('bid', 'ofr'):
            assigned = 'our'
        if (assigned == 'our' and fields.get('counterparty_account_raw') in names
                or assigned == 'counterparty' and fields.get('our_account_raw') in names):
            assigned = None
        code = None
        if amount != deal_vol:
            code, reason = 'DEAL_ALLOCATION_VOLUME_CONFLICT', '分配合计与成交量不一致，明细待核'
        elif assigned is None:
            code, reason = 'DEAL_ALLOCATION_PARTY_UNRESOLVED', '分配合计与成交量相符，账户归属待核'
        if code:
            issues.append({'message_id': mid, 'source': 'deal_terms', 'target_ref': deal['deal_id'],
                           'deal_id': deal['deal_id'], 'code': code, 'reason': reason})
        key = 'unassigned_account_allocations' if code else (
            'account_allocations' if assigned == 'our' else 'counterparty_account_allocations'
        )
        if fields.get(key) == grp_entries and (code or not fields.get('unassigned_account_allocations')):
            continue
        fields[key] = grp_entries
        changed = True
        if not code:
            resolved_any = True
            fields[assigned + '_account_raw'] = ' / '.join(names)
            fields['account_allocation_message_id'] = mid
    if not changed:
        return
    if resolved_any and not any(
        it.get('message_id') == mid and it.get('deal_id') == deal['deal_id']
        and it.get('code') in ('DEAL_ALLOCATION_VOLUME_CONFLICT', 'DEAL_ALLOCATION_PARTY_UNRESOLVED')
        for it in issues
    ):
        fields.pop('unassigned_account_allocations', None)
    if mid not in (deal.get('source_message_id'), deal.get('updated_message_id')):
        deal['version'] = int(deal.get('version') or 1) + 1
        deal['updated_message_id'] = mid
    state.setdefault('_deal_amend_allow', []).append(deal['deal_id'])
    if deal.get('source_message_id') != mid:
        _record_amendment(state, amendment_results, target_type='deal', entity=deal,
                          before_fields=before, after_fields=fields, attribution_level='L1_EXPLICIT_BOND',
                          raw_tokens={}, message_id=mid)
    if not any(t.get('deal_id') == deal['deal_id'] for t in deal_results):
        deal_results.append(copy.deepcopy(deal))
        message_items.append(copy.deepcopy(deal))


def _bond_name_core(name: str | None) -> str:
    return re.sub(r'^\d{2}|\s+|\([^()]*\)', '', str(name or ''))


def _parse_account_allocation(text: str, live_deals: list[dict]) -> dict | None:
    """解析成交后的账户分配句。返回 {bond_ref, items:[{account, volume_wan}], remainder_account}；不像分配句时返回 None。"""
    s = str(text or '').strip()
    if not s or len(s) > 120 or '\n' in s:
        return None
    if QUESTION_MARKER_RE.search(s) or CONDITIONAL_RE.search(s):
        return None
    if re.search(r'\d+\.\d+|(?<![A-Za-z])(?:bid|ofr|offer|done)(?![A-Za-z])|出给|成交|\d{6,9}', s, re.I):
        return None
    work = s
    remainder_account = None
    rem_m = _ALLOC_REMAINDER_RE.search(work)
    if rem_m:
        remainder_account = rem_m.group(1).strip()
        work = work[:rem_m.start()] + ' ' * (rem_m.end() - rem_m.start()) + work[rem_m.end():]
    hits = []
    for am in ACCOUNT_KEYWORDS_RE.finditer(work):
        if re.search(r'MTN|PPN|SCP|CP|CD|永续|二级', am.group(0), re.I):
            continue
        hits.append([am.start(), am.end()])
    if not hits and not remainder_account:
        return None
    # 句首券简称（如「辽能」「汇通」）：必须能对上一笔有效成交的券名
    bond_ref = None
    lead_end = hits[0][0] if hits else (rem_m.start() if rem_m else 0)
    lead_m = re.match(r'\s*([\u4e00-\u9fffA-Za-z0-9]{2,8}?)\s*$', work[:lead_end]) if lead_end else None
    if lead_m:
        cand = lead_m.group(1)
        for k in range(len(cand), 1, -1):
            frag = cand[:k]
            if any(frag in _bond_name_core((d.get('fields') or {}).get('bond_name')) for d in live_deals):
                bond_ref = frag
                lead_cut = lead_m.start(1) + k
                work = ' ' * lead_cut + work[lead_cut:]
                break
    # 账户名向左延伸到分隔符（「华能瑞诚18」的关键词命中在「瑞诚18」）
    for h in hits:
        a = h[0]
        while a > 0 and work[a - 1] not in _ALLOC_SEP_CHARS and re.match(r'[\u4e00-\u9fffA-Za-z]', work[a - 1]) and work[a - 1] not in '各放':
            a -= 1
        h[0] = a
    items: list[dict] = []
    clauses: list[tuple[int, int]] = []
    start = 0
    for idx, ch in enumerate(work + '，'):
        if ch in '，,；;。':
            clauses.append((start, idx))
            start = idx + 1
    for ca, cb in clauses:
        c_hits = [h for h in hits if ca <= h[0] < cb]
        if not c_hits:
            continue
        c_vols = [vm for vm in _ALLOC_VOLUME_RE.finditer(work, ca, cb)]
        each = '各' in work[ca:cb]
        for i, h in enumerate(c_hits):
            acc = work[h[0]:h[1]].strip()
            vol = None
            if each and len(c_vols) == 1:
                vol = parse_single_volume(c_vols[0].group(0))
            else:
                nxt = c_hits[i + 1][0] if i + 1 < len(c_hits) else cb
                own = [vm for vm in c_vols if h[1] <= vm.start() < nxt]
                if own:
                    vol = parse_single_volume(own[0].group(0))
            items.append({'account': acc, 'volume_wan': vol, 'remainder': False})
    has_vol = any(it['volume_wan'] is not None for it in items)
    if not (has_vol or remainder_account):
        return None
    if not items and not bond_ref and not remainder_account:
        return None
    return {'bond_ref': bond_ref, 'items': items, 'remainder_account': remainder_account}


def _deal_has_account(state: dict, deal: dict) -> bool:
    if (deal.get('fields') or {}).get('our_account_raw'):
        return True
    inq = _inquiry_by_id(state, deal.get('inquiry_id'))
    return bool(inq and (inq.get('fields') or {}).get('our_account_raw'))


def _distribute_allocations(deals: list[dict], items: list[dict]) -> dict[str, list[dict]]:
    """按顺序把账户分配项分到各张成交：单张合计不超过成交量，超出的部分顺延到下一张；只有一张或成交量未知时整体挂上。"""
    out: dict[str, list[dict]] = {d['deal_id']: [] for d in deals}
    if len(deals) <= 1:
        if deals:
            out[deals[0]['deal_id']] = [dict(it) for it in items]
        return out
    queue = [dict(it) for it in items]
    for idx, d in enumerate(deals):
        cap = (d.get('fields') or {}).get('volume_wan')
        last = idx == len(deals) - 1
        if cap is None:
            out[d['deal_id']].extend(queue)
            queue = []
            break
        cap = float(cap)
        while queue and (cap > 1e-6 or queue[0].get('volume_wan') is None):
            it = queue[0]
            v = it.get('volume_wan')
            if v is None:
                out[d['deal_id']].append(dict(it))
                queue.pop(0)
                continue
            take = min(float(v), cap)
            out[d['deal_id']].append({**it, 'volume_wan': take})
            cap -= take
            if float(v) - take <= 1e-6:
                queue.pop(0)
            else:
                it['volume_wan'] = float(v) - take
        if last and queue:
            # 分配量超过成交合计：不再堆到成交上，只保留在询价的全量明细里
            queue = []
    return out


def _consume_post_deal_allocation(
    state: dict,
    message: dict,
    text: str,
    *,
    amendment_results: list[dict],
    current_items: list[dict],
    intents: list[str],
    attribution_records: list[tuple[str, str]],
    target_inquiry_ids: list[str],
    rep: '_ReportCtx | None' = None,
    issues: list[dict] | None = None,
) -> bool:
    """S7：把成交后的账户分配句写到对应成交与询价的 our_account_raw / account_allocations。处理了就返回 True。"""
    live = [d for d in _implicit_amend_candidates(state, message, text) if d.get('deal_id')]
    if not live:
        return False
    parsed = _parse_account_allocation(text, live)
    if parsed is None:
        return False
    mid = message['message_id']
    if parsed['bond_ref']:
        same_bond = [d for d in live if parsed['bond_ref'] in _bond_name_core((d.get('fields') or {}).get('bond_name'))]
        latest_src = same_bond[-1].get('source_message_id') if same_bond else None
        targets = [d for d in same_bond if d.get('source_message_id') == latest_src]
    else:
        # 没点券：只认刚结案（近 4 轮内）且唯一的那笔成交，避免把未成交询价的户名写到旧成交上
        recent = int(state.get('turn_seq', 0)) - int(state.get('last_closed_turn_seq') or -99) <= 4
        open_inqs = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
        latest_src = live[-1].get('source_message_id')
        batch = [d for d in live if d.get('source_message_id') == latest_src]
        # 旁边还有未结案询价且没点名时不抢已成交的券（AGENTS 成交门闩口径）
        targets = batch if (len(batch) == 1 and recent and not open_inqs) else []
    if not targets:
        return False
    items = [dict(it) for it in parsed['items']]
    rem_acc = parsed['remainder_account']
    target_total = sum(float((d.get('fields') or {}).get('volume_wan') or 0.0) for d in targets)
    explicit_sum = sum(float(it['volume_wan'] or 0.0) for it in items)
    if target_total and explicit_sum > target_total + 1e-6:
        if issues is not None:
            issues.append({'message_id': mid, 'code': 'DEAL_ALLOCATION_VOLUME_CONFLICT',
                           'reason': '产品分配量超过可分配成交量，保留原分配待核'})
        attribution_records.append(('UNRESOLVED', '产品分配量超过已成交量'))
        return True
    others: list[dict] = []
    if rem_acc:
        if target_total - explicit_sum > 1e-6:
            items.append({'account': rem_acc, 'volume_wan': target_total - explicit_sum, 'remainder': True})
        else:
            batch_srcs = {d.get('source_message_id') for d in targets}
            target_ids = {d.get('deal_id') for d in targets}
            others = [
                d for d in live
                if d.get('source_message_id') in batch_srcs and d.get('deal_id') not in target_ids and not _deal_has_account(state, d)
            ]
    if not items and not others:
        return False

    def _apply(deal: dict, allocs: list[dict], inq_allocs: list[dict] | None = None) -> None:
        if not allocs:
            return
        inq_allocs = allocs if inq_allocs is None else inq_allocs
        accounts = list(dict.fromkeys(a['account'] for a in allocs if a.get('account')))
        inq_accounts = list(dict.fromkeys(a['account'] for a in inq_allocs if a.get('account')))
        df = deal.setdefault('fields', {})
        if df.get('account_allocations') == allocs and df.get('our_account_raw') == ' / '.join(accounts):
            _link_message_entity(state, mid, deal['deal_id'])
            return
        before_deal = copy.deepcopy(df)
        df['account_allocations'] = copy.deepcopy(allocs)
        df['our_account_raw'] = ' / '.join(accounts) if accounts else df.get('our_account_raw')
        df['account_allocation_message_id'] = mid
        deal['version'] = int(deal.get('version') or 1) + 1
        deal['updated_message_id'] = mid
        state.setdefault('_deal_amend_allow', []).append(deal['deal_id'])
        _record_amendment(
            state, amendment_results, target_type='deal', entity=deal,
            before_fields=before_deal, after_fields=df, attribution_level='L5_TEMPORAL_FOCUS',
            raw_tokens={'our_account_raw': (df.get('our_account_raw'), None)}, message_id=mid,
        )
        state.setdefault('_deal_supplements_turn', []).append(deal['deal_id'])
        current_items.append(copy.deepcopy(deal))
        _link_message_entity(state, mid, deal['deal_id'])
        inq = _inquiry_by_id(state, deal.get('inquiry_id'))
        if inq is not None:
            before_f = copy.deepcopy(inq['fields'])
            inq['fields']['account_allocations'] = copy.deepcopy(inq_allocs)
            if inq_accounts:
                inq['fields']['our_account_raw'] = ' / '.join(inq_accounts)
            if inq['fields'] != before_f:
                inq['version'] += 1
                inq['updated_message_id'] = mid
                if mid not in inq['source_message_ids']:
                    inq['source_message_ids'].append(mid)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=inq,
                    before_fields=before_f,
                    after_fields=inq['fields'],
                    attribution_level='L5_TEMPORAL_FOCUS',
                    raw_tokens={'our_account_raw': (inq['fields'].get('our_account_raw'), None)},
                    message_id=mid,
                )
                current_items.append(copy.deepcopy(inq))
            target_inquiry_ids.append(inq['inquiry_id'])
            _link_message_entity(state, mid, inq['inquiry_id'])

    if items:
        # 多张同券成交单：按顺序把分配项灌进各张成交，单张合计不超过该张成交量（r149：两张 5000 → 一单一户）。
        # 询价上记全量分配明细（同一询价可能对应多张成交）。
        per_deal = _distribute_allocations(targets, items)
        for d in targets:
            for_inquiry = [part for leg in targets if leg.get('inquiry_id') == d.get('inquiry_id')
                           for part in per_deal.get(leg['deal_id'], ())]
            _apply(d, per_deal.get(d['deal_id']) or [], for_inquiry)
    for d in others:
        _apply(d, [{'account': rem_acc, 'volume_wan': (d.get('fields') or {}).get('volume_wan'), 'remainder': True}])
    if rep is not None:
        seg_rec = rep.open_line(text)
        seg_rec.speech_act = 'SUPPLEMENT_ONLY'
        seg_rec.written_fields.extend(['our_account_raw', 'account_allocations'])
        seg_rec.target_refs.extend([d['deal_id'] for d in [*targets, *others]])
        rep.close_line('RESOLVED')
    if 'SUPPLEMENT' not in intents:
        intents.append('SUPPLEMENT')
    bond_lbl = parsed['bond_ref'] or ((targets[0].get('fields') or {}).get('bond_name') or '')
    attribution_records.append((
        'L5_TEMPORAL_FOCUS',
        f"成交后账户分配：{bond_lbl} → {len(targets)} 笔成交"
        + (f"，剩余放 {rem_acc}（{len(others)} 笔同批成交）" if others else '')
        + "；只写本方户名与分配明细，不改成交价量方向",
    ))
    return True


def _turn_matches_name(obj, name):
    """标的先于数值。两字简称只在明确选择、排除的局部范围内展开。"""
    f = obj['fields']
    if re.fullmatch(r'\d{6,9}(?:\.[a-z]{2})?', name, re.I):
        code, market = split_code_market(name.upper())
        return str(f.get('bond_code') or '').split('.')[0] == code and (
            '.' not in name or not f.get('market') or f['market'] == market)
    code = str(f.get('bond_code') or '').split('.')[0]
    if code and f.get('market') and f.get('bond_name'):
        full = code+'.'+str(f['market'])
        normalized = re.sub(r'[\s()（）]', '', name).upper()
        if normalized in ((full+f['bond_name']).upper(),(f['bond_name']+full).upper()):
            return True
    if len(name) < 2 or name in GENERIC_BOND_STEMS:
        return False
    bond = f.get('bond_name') or ''
    if name.upper() in {v.upper() for v in _build_bond_aliases(bond, f.get('bond_code'), f.get('market'))}:
        return True
    # 银行简称仅用于同一银行资本工具，不能扩散到含“招商”的券商或其他发行人。
    bank = BANK_SHORT_ALIASES.get(name)
    return bool(bank and bank.endswith('银行') and re.match(
        r'^(?:\d{2})?(?:中国)?' + re.escape(bank[:-2]) + r'(?:银行)?(?:永续|二级资本|二级债)', bond))


def _spot_reference_failure(state, message, reference, text):
    """不同来源的强证据必须相容；不能在后续分支按新价量重新选一笔。"""
    error = conversation_reference_issue(message)
    if error:
        return error
    if reference.get('diverged'):
        return 'REPLY_SNAPSHOT_DIVERGED'
    mid, explicit = reference.get('ref_message_id'), message.get('target_quote_id')
    ids = set(reference.get('linked_ids') or ())
    facts = dict(state['sources'].get(mid) or {})
    current_time = _message_epoch_hours(message.get('message_time'))
    source_time = _message_epoch_hours(facts.get('message_time'))
    for key in ('reply_snapshot','reply_context','reply_reference'):
        ref = message.get(key)
        if not isinstance(ref,dict):
            continue
        nested = ref.get('target_quote_id')
        if nested is not None:
            if not isinstance(nested,str) or not nested.strip() or (explicit and explicit!=nested):
                return 'REFERENCE_TARGET_CONFLICT'
            explicit = nested
        ordinal = ref.get('target_ordinal')
        if ordinal is not None:
            if type(ordinal)!=int or not 1<=ordinal<=len(ids):
                return 'REFERENCE_TARGET_CONFLICT'
            position = reference['linked_ids'][ordinal-1]
            if explicit and explicit!=position:
                return 'REFERENCE_TARGET_CONFLICT'
            explicit = position
        if (ref.get('source_text_complete') is False or ref.get('withdrawn')
                or str(ref.get('status') or '').strip().lower() in (
                    'ambiguous','invalid','unresolved','withdrawn','missing','deleted',
                    'cancelled','canceled','expired','superseded','revoked')):
            return 'REFERENCE_UNRESOLVED'
        if ref.get('message_time'):
            ts = _message_epoch_hours(ref['message_time'])
            if ts is None or (current_time is not None and ts>current_time):
                return 'REFERENCE_NOT_PRIOR'
            if source_time is not None and abs(ts-source_time)>1e-7:
                return 'REFERENCE_TARGET_CONFLICT'
            source_time=ts
        for field in ('message_direction','sender_id','counterparty_id'):
            v = ref.get(field)
            if v and facts.get(field) and str(v)!=str(facts[field]):
                return 'REFERENCE_TARGET_CONFLICT'
            if v:
                facts[field]=v
        for field in ('raw_text','text'):
            value = ref.get(field)
            if not isinstance(value,str) or not value.strip():
                continue
            first = facts.get('raw_text') or ''
            a,b = _norm_compare_text(first),_norm_compare_text(value)
            if a and a!=b and not (len(first)>=100 and b.startswith(a)):
                return 'REPLY_SNAPSHOT_DIVERGED'
            facts['raw_text']=value
    if source_time is not None and current_time is not None and source_time>current_time:
        return 'REFERENCE_NOT_PRIOR'
    if mid and explicit and explicit not in ids:
        matched = any(explicit == i.get('business_quote_id') and i.get('inquiry_id') in ids
                      for i in state['inquiries'])
        if not matched:
            return 'REFERENCE_TARGET_CONFLICT'
    if not (mid or explicit):
        return None
    source = state['sources'].get(mid) or {}
    if source.get('withdrawn') or source.get('invalid_terms'):
        return 'REFERENCE_TARGET_CONFLICT'
    if explicit:
        ids = {explicit}
    if any(d['deal_id'] in ids and d.get('status') in ('cancelled','withdrawn')
           for d in state.get('deals',())):
        return 'REFERENCE_TARGET_CONFLICT'
    if any(i['inquiry_id'] in ids and i.get('last_trade_withdrawn') for i in state['inquiries']):
        return 'REFERENCE_TARGET_CONFLICT'
    if ids and not re.search('另起|另报|继续|再来|再出|新开|补充简称|改券',text):
        anchors,_ = _match_explicit_bonds_in_text(state, text)
        linked = [o for key in ('quotes','inquiries','deals') for o in state[key] if _lot_is_referenced(o,ids)]
        # 已经有明确引用也要核对口头简称。不能把另一券的修改静默应用到被引券。
        named = re.match(r'^(?:把|将|请|麻烦)?([\u4e00-\u9fff]{2,6}?)(?:那笔|这笔|那只|这只|的)?'
                         r'(?=(?:价格?|量|数量|收益率|成交)?(?:改|更正|调整|取消|撤))',text)
        if named and named[1] in BANK_SHORT_ALIASES and linked and not any(
                _turn_matches_name(o,named[1]) for o in linked):
            return 'REFERENCE_TARGET_CONFLICT'
        if anchors and linked and any(not any(_matches_anchor(o, a) for o in linked) for a in anchors):
            return 'AMBIGUOUS_CANCEL_TARGET' if '撤' in text else 'REFERENCE_TARGET_CONFLICT'
    if reference.get('readonly_recovered') and re.search(r'改|修改|更改|更正|调整|变更|撤|取消|作废|换户', text or ''):
        return 'REFERENCE_TARGET_CONFLICT'
    if explicit and not message.get('target_quote_id'):
        reference['selected_target']=explicit
    return None


def _spot_edit_scope(state, message, reference, plan):
    refs = _lot_reference_ids(message,reference)
    quoted = bool(reference.get('has_reference') or message.get('target_quote_id'))
    focus = state.get('conversation_focus') or {}
    kind = plan.get('kind')
    clauses = plan['clauses']
    ordinal = (any(_EDIT_ORDINAL.fullmatch(c['name']) for c in clauses)
               or any(_EDIT_ORDINAL.fullmatch(v) for v in plan['exclude']))
    listed = bool(ordinal or plan['exclude'] or any(c.get('all') for c in clauses))
    named = any(c['name'] for c in clauses)
    if quoted:
        deals = _reply_deals(state,message)
        if deals:
            # 同一消息既有成交又有另一券询价，不能只取第一类目标。
            other = [o for o in state['inquiries'] if o['inquiry_id'] in refs
                     and not any(d.get('inquiry_id') == o['inquiry_id'] for d in deals)]
            if other and not kind and not named:
                return None, []
            if kind != 'inquiry' and not (other and named and all(
                    any(_turn_matches_name(o,c['name']) for o in other) for c in clauses)):
                return 'deal', deals
        if kind == 'deal' or not refs:
            return None, []
        linked = [o for o in state['inquiries'] if _lot_is_referenced(o,refs)]
        # 明确引用父询价不能在跨日或已撤销后绕回在谈态。
        if any(not _inquiry_on_message_day(state,o,message) or _is_focus_closed(state,o) for o in linked):
            return None,[]
        return 'inquiry', linked
    if kind and focus.get('stage') and kind != focus.get('stage') and (not named or listed):
        return None,[]
    stage = kind or focus.get('stage')
    if stage not in ('deal','inquiry'):
        return stage,[]
    if ordinal and len(focus.get('group_ids') or ()) < 2:
        # 相邻单笔可按明确券名或整体指令筛选，时间顺序不提供“第几笔”的原组序号。
        return None,[]
    if (not named or listed) and (stage=='deal' or listed) and not (
            state.get('sources',{}).get(focus.get('message_id'))or{}).get('scoped_change'):
        earlier, rows = _collective_targets(state,message,reference)
        if earlier == ('deal' if stage=='deal' else 'order') and len(rows)>1:
            return stage,rows
    ids = focus.get('group_ids') if listed or named else focus.get('ids')
    if stage == 'deal':
        pool = [v for v in _live_deals(state) if _deal_on_message_day(state,v,message)]
    else:
        pool = [v for v in _active_inquiries(state) if not _is_focus_closed(state,v)
                and _inquiry_on_message_day(state,v,message)]
    if not focus and not listed:
        return stage,pool
    if named and not listed:
        # 非整组选单先按明确标的查询当日同类对象，而不是焦点中的最后一只。
        return stage,pool
    registry = {v[stage+'_id']:v for v in pool}
    if not ids or any(i not in registry for i in ids):
        return None,[]
    return stage,[registry[i] for i in ids]


def _spot_edit_values(state, message, plan, stage, pool):
    """以同一前态计算所有操作。排除未命中、多解、原量缺失或越界均不写入。"""
    key = stage + '_id'
    def choose(name):
        if not name:
            return pool
        ordinal = _EDIT_ORDINAL.fullmatch(name)
        if not ordinal:
            return [v for v in pool if _turn_matches_name(v,name)]
        number = _collective_count(ordinal[1])
        return pool[number-1:number] if number and 0<number<=len(pool) else []
    excluded = set()
    for pos,name in enumerate(plan['exclude']):
        hits = [v[key] for v in choose(name)]
        if len(hits)!=1:
            return []
        excluded.update(hits)
        plan['protected'][pos].extend([hits,'keep'])
    ops = {}
    for c in plan['clauses']:
        if c.get('count') and _collective_count(c['count']) != len(pool):
            return []
        matches = choose(c['name'])
        selected = [o for o in matches if o[key] not in excluded]
        if not selected or (len(selected)!=1 and not c.get('all')):
            return []
        c['target_ids'] = [o[key] for o in selected]
        for row in selected:
            if c['field']=='cancel':
                return [(row,{'cancel':True})] if len(selected)==1 else []
            props = ops.setdefault(row[key], (row,{}))[1]
            field, value = c['field'], c['value']
            if field=='volume_wan':
                if stage=='inquiry' and message.get('message_direction')=='received':
                    field = 'counter_volume_wan'
                if c['delta']:
                    original = row['fields'].get(field)
                    if original is None:
                        return []
                    value = float(Decimal(str(original))+c['delta']*Decimal(str(value)))
                if value <= 0:
                    return []
                if stage=='deal':
                    if not _valid_trade_size(value):
                        return []
                    if len(pool)>1 and any(len(row['fields'].get(k) or ())>1 for k in ('account_allocations','counterparty_account_allocations')):
                        return []
                elif field=='volume_wan' and (row['fields'].get('filled_volume_wan')or 0)>value:
                    return []
                if len(c['parts'])>1 and not c['delta']:
                    props['volume_parts_wan']=c['parts']
            elif not resolve_delivery_date(value,message.get('message_time')):
                return []
            if field in props and props[field]!=value:
                return []
            props[field]=value
    return list(ops.values())


def _extra_supply_plan(state, message, reference, text):
    """同一对手紧接单档实盘再给量。只在原盘仍未被承接时累加。"""
    if (message.get('message_direction')!='received' or not message.get('sender_id')
            or reference.get('has_reference') or message.get('target_quote_id')
            or not re.match(r'^(?:还有|另有|再有|追加)',text)):
        return None
    match = re.fullmatch(rf'(?:还有|另有|再有|追加)\s*({_SPOT_SIZE_ITEM})[了哈呀~～。!！\s]*',text,re.I)
    ids = state.get('seen_message_ids') or []
    focus = state.get('conversation_focus') or {}
    if not match or len(ids)<2 or focus.get('stage')!='inquiry' or len(focus.get('ids') or ())!=1:
        return None
    mid = ids[-2]
    src = state['sources'].get(mid) or {}
    order = _inquiry_by_id(state,focus['ids'][0])
    if (not order or order.get('updated_message_id')!=mid or src.get('withdrawn') or src.get('invalid_terms')
            or src.get('message_direction')!='received' or src.get('sender_id')!=message['sender_id']
            or _business_date(src)!=_business_date(message) or order.get('our_participated') or order.get('created_by_our')
            or order.get('last_proposer')!='counter' or order.get('last_vol_proposer')!='counter'
            or order.get('status')!='negotiating' or order.get('has_pending_ask') or order.get('limited_size_offer')):
        return None
    f = order['fields']
    original, extra = f.get('counter_volume_wan'), parse_single_volume(match[1])
    if (not original or not extra or f.get('filled_volume_wan') or f.get('volume_wan') or f.get('yield_pct')
            or not _num_close(f.get('counter_yield_pct'),order.get('firm_counter_yield_pct'))):
        return None
    qid = f.get('counter_market_quote_id')
    if qid:
        side = f.get('counter_market_quote_side')
        if (side not in ('bid','ofr') or f.get('counter_market_source_message_id')!=mid
                or not _num_close(original,f.get('counter_market_'+side+'_volume_wan'))
                or not _num_close(f.get('counter_yield_pct'),f.get('counter_market_'+side+'_yield_pct'))):
            return None
    parts = f.get('counter_volume_parts_wan') or [original]
    total = float(Decimal(str(original))+Decimal(str(extra)))
    return dict(kind='quote' if qid else 'inquiry', source_quote=qid, exclude=[],
                clauses=[dict(name='', start=0, end=len(text), field='volume_wan', value=total, delta=0,
                              parts=[*parts,extra])])


def _edit_market_order(state, message, reference, text, program, quotes, quote_targets, changes):
    """只有原挂盘方可在报价阶段更改活跃原档，沿用行情编号与报价侧。"""
    focus = state.get('conversation_focus') or {}
    restricted = _lot_reference_ids(message,reference)
    implicit = not reference.get('has_reference') and not message.get('target_quote_id')
    if implicit:
        derived_quote = (program or {}).get('source_quote')
        if not derived_quote and focus.get('stage')!='quote':
            return None
        restricted = {derived_quote} if derived_quote else set(focus.get('ids') or ())
    elif (any(_lot_is_referenced(i,restricted) for i in state['inquiries'])
          and (program or {}).get('kind')!='quote' and not text.lstrip().startswith('报价')):
        return None
    per_price = re.fullmatch(
        r'\s*(?:(?:报价|成交价格?|价|价格|收益率)\s*(?:改|修改|更改|调|调整|变更|更正)(?:一下|下)?(?:成|为|到|至)?'
        r'|(?:改|修改|更改|调|调整|变更|更正)(?:一下|下)?(?:报价|价格?|收益率)(?:成|为|到|至)?)\s*(\d{1,2}\.\d+)%?[。!！]?\s*',
        text,
    )
    if not per_price and (not program or not program.get('clauses') or program.get('blocked')):
        return None
    if program and (program.get('kind') not in ('','quote') or program.get('exclude')
                    or len(program['clauses'])!=1 or program['clauses'][0].get('all')):
        return None
    clause = (program['clauses'][0] if program else {})
    if not per_price and clause.get('field')!='volume_wan':
        return None
    candidates = [q for q in state['quotes'] if q['quote_id'] in restricted and
                  (not clause.get('name') or _turn_matches_name(q,clause['name']))]
    if len(candidates)!=1:
        return False if implicit or program and program.get('kind')=='quote' else None
    quote = candidates[0]
    fields = quote['fields']
    side = fields.get('quote_side')
    if (quote.get('status')!='active' or quote.get('message_direction')!=message.get('message_direction')
            or (quote.get('sender_id') and message.get('sender_id') and quote.get('sender_id')!=message.get('sender_id'))
            or side not in ('bid','ofr')
            or fields.get('volume_lots') or quote['quote_id'] in _closed_quote_ids(state)):
        return False
    before = copy.deepcopy(fields)
    if per_price:
        price = float(per_price[1])
        if not (0<price<=15) or fields.get('net_price') or fields.get('full_price'):
            return False
        fields.update(yield_pct=price,anchor_yield_pct=price,raw_price_token=per_price[1])
        fields[side+'_yield_pct'] = price
        leg = (fields.get('market_prices') or {}).get(side)
        if leg:
            leg['value'] = price
    else:
        value = clause['value']
        if clause['delta']:
            base = fields.get(side+'_volume_wan')
            if base is None:
                return False
            value = float(Decimal(str(base))+clause['delta']*Decimal(str(value)))
        if value <= 0:
            return False
        fields[side+'_volume_wan']=fields['volume_wan']=value
        fields[side+'_volume_parts_wan'] = clause['parts'] if not clause['delta'] else [value]
    if before == fields:
        return True
    mid=message['message_id']
    quote.update(updated_message_id=mid,version=quote.get('version',1)+1,terms_changed_message_id=mid)
    quote.setdefault('source_message_ids',[]).append(mid)
    anchor=state['bond_anchors'].get(_field_anchor_key(state,fields))
    if anchor and anchor.get('last_quote_id')==quote['quote_id']:
        anchor.update({k:fields[k] for k in (side+'_yield_pct',side+'_volume_wan') if fields.get(k) is not None})
        anchor.update(updated_message_id=mid,last_yield_pct=fields.get('yield_pct'))
    _record_amendment(state,changes,target_type='quote',entity=quote,before_fields=before,after_fields=fields,
                      attribution_level='L5_TEMPORAL_FOCUS' if implicit else 'L2_REPLY_REFERENCE',
                      raw_tokens={},message_id=mid)
    _link_message_entity(state,mid,quote['quote_id'])
    for order in _active_inquiries(state):
        f = order['fields']
        if _is_focus_closed(state,order) or f.get('counter_market_quote_id')!=quote['quote_id']:
            continue
        if order.get('pending_partial'):
            _invalidate_sized_proposal(state,order)
        # 仅更新仍直接取自该档的对手价格或数量。独立议价有自己的证据，不能被行情替换。
        old_source = f.get('counter_market_source_message_id')
        derived = (not order.get('our_participated') and not order.get('created_by_our')
                   and order.get('updated_message_id')==old_source
                   and order.get('last_proposer')=='counter' and order.get('last_vol_proposer')=='counter')
        _stamp_counter_market(order,quote,state)
        order['source_quote_version'] = quote['version']
        if derived:
            if per_price:
                f['counter_yield_pct'] = order['firm_counter_yield_pct'] = fields[side+'_yield_pct']
            else:
                f['counter_volume_wan'] = fields[side+'_volume_wan']
                _set_size_parts(f,fields[side+'_volume_parts_wan'],'counter_')
            order.update(updated_message_id=mid,terms_changed_message_id=mid,
                         version=order.get('version',1)+1)
            order.setdefault('source_message_ids',[]).append(mid)
            _enrich_inquiry_bid_ofr_highlight(order)
            _link_message_entity(state,mid,order['inquiry_id'])
    quote_targets.append(quote['quote_id'])
    quotes.append(copy.deepcopy(quote))
    return True


def _invalidate_sized_proposal(state,order):
    old = order.pop('pending_partial',None)
    if old:
        source = state['sources'].get(old['message_id'])
        if source:
            source['invalid_terms'] = True


def _additional_execution(state, message, reference, plan):
    """明确再成交时只取唯一原单的券、方向、价格依据，新一笔没有原询价的余额或产品。"""
    if not plan.get('confirmed') or not _valid_trade_size(plan.get('quantity')) or reference.get('diverged'):
        return None
    if reference.get('has_reference') or message.get('target_quote_id'):
        candidates = _reply_deals(state, message)
        if not candidates:
            # 可以指向已结束的原询价。只借用唯一对应的成交事实，不能重新打开原单。
            refs = _lot_reference_ids(message, reference)
            orders = [i for i in state['inquiries'] if _lot_is_referenced(i, refs)]
            if len(orders) != 1 or not orders[0].get('deal_locked') or orders[0].get('source_withdrawn'):
                return None
            candidates = [d for d in _live_deals(state) if d.get('inquiry_id') == orders[0]['inquiry_id']]
    else:
        focus = state.get('conversation_focus') or {}
        if focus.get('stage') != 'deal':
            return None
        candidates = [d for d in _live_deals(state) if d['deal_id'] in (focus.get('ids') or ())]
    if plan.get('name'):
        candidates = [d for d in candidates if _turn_matches_name(d, plan['name'])]
    if len(candidates) != 1:
        return None
    basis = candidates[0]
    fields = basis['fields']
    side = fields.get('our_direction')
    sent = message['message_direction'] == 'sent'
    if (not _deal_on_message_day(state, basis, message) or _different_trade_sender(state, basis, message)
            or basis.get('status') in ('withdrawn', 'cancelled') or side not in ('bid', 'ofr')
            or not (fields.get('bond_code') or fields.get('bond_name'))
            or (plan.get('side') and (plan['side'] == side) != sent)
            or not any(fields.get(k) is not None for k in _OFFER_PRICE_KEYS)):
        return None
    # 未给价时沿用已明确的成交价型。新报收益率不能与上次净价被拼成一组。
    terms = {k: fields.get(k) for k in ('bond_code','bond_name','market','our_direction','exercise_flag','tenor_raw')}
    if plan.get('rate') is not None:
        if not 0 < plan['rate'] <= 15:
            return None
        terms.update(yield_pct=plan['rate'], our_price_form='收益率')
    else:
        terms.update({k: fields.get(k) for k in _OFFER_PRICE_KEYS})
        terms['our_price_form'] = fields.get('price_form') or '收益率'
    terms.update(volume_wan=plan['quantity'], filled_volume_wan=0.0, our_direction_source='previous_deal',
                 counterparty_institution_raw=fields.get('counterparty_name'),
                 counterparty_institution_from_session=fields.get('counterparty_from_session'))
    mid = message['message_id']
    iid = _alloc_id(state, 'inquiry', 'si')
    msg_day = _business_date(message)
    order = dict(inquiry_id=iid, business_quote_id='sqi-' + iid.split('-', 1)[1],
                 source_deal_id=basis['deal_id'], related_quote_ids=[], status='inquiring', version=0,
                 created_by_our=sent, our_participated=True,
                 business_date=msg_day if msg_day != '1970-01-01' else state.get('business_date', '1970-01-01'),
                 created_message_id=mid, updated_message_id=mid,
                 updated_turn_seq=state['turn_seq'], updated_epoch_hours=_message_epoch_hours(message.get('message_time')),
                 source_message_ids=[], last_proposer='our' if sent else 'counter',
                 counterparty_sender_id=message.get('sender_id') if not sent else basis.get('counterparty_sender_id'),
                 fields=terms)
    state['inquiries'].append(order)
    _upsert_bond_anchor(state, bond_code=terms.get('bond_code'), bond_name=terms.get('bond_name'),
                        market=terms.get('market'), inquiry_id=iid, message_id=mid)
    return order


def _sized_acceptance_target(state, message, reference, plan):
    """明确的另笔成交须重新建单。首次承接才匹配本次在谈提议。"""
    if plan.get('invalid'):
        return None
    if plan['extra']:
        return _additional_execution(state, message, reference, plan)
    refs = _lot_reference_ids(message, reference)
    focus = state.get('conversation_focus') or {}
    if reference.get('has_reference') and not refs:
        return None
    if not refs and focus.get('stage') not in ('inquiry', 'quote'):
        return None
    pool = []
    for order in state['inquiries']:
        if not _inquiry_on_message_day(state, order, message):
            continue
        if refs and not _lot_is_referenced(order, refs):
            continue
        if plan['name'] and not _turn_matches_name(order, plan['name']):
            continue
        if not refs and not plan['name'] and order['inquiry_id'] not in (focus.get('ids') or ()):
            continue
        if _is_focus_closed(state, order):
            continue
        if not order.get('source_withdrawn'):
            pool.append(order)
    if len(pool) != 1:
        return None
    order = pool[0]
    f = order['fields']
    sent = message.get('message_direction') == 'sent'
    side = f.get('our_direction')
    if (side not in ('bid','ofr') or f.get('our_direction_source') == 'default_bid'
            or not (f.get('bond_name') or f.get('bond_code'))
            or plan['side'] and ((plan['side'] == side) != sent)):
        return None
    base = f.get('volume_wan') or f.get('counter_volume_wan')
    if not base or plan['quantity'] > base + 1e-6:
        return None
    if not plan['confirmed']:
        # 提议人和被引用报价的发布人可以不同。记录当轮实际采用的价，不在确认轮重新猜。
        rate = plan['rate']
        if rate is None:
            price_source = 'counter_' if order.get('last_proposer')=='counter' else ''
            rate = f.get(price_source+'yield_pct')
        if not rate or not 0<rate<=15:
            return None
        plan['rate'] = rate
    else:
        party = 'counter' if sent else 'our'
        pending = order.get('pending_partial')
        if pending:
            source = state['sources'].get(pending['message_id']) or {}
            if (pending.get('version') != order.get('version') or pending.get('quantity') != plan['quantity']
                    or pending.get('proposer') != party or not pending.get('rate')
                    or source.get('invalid_terms') or source.get('withdrawn') or not source.get('partial_take_proposal')
                    or plan['rate'] is not None and not _num_close(plan['rate'],pending['rate'],tol=0)
                    or reference.get('ref_message_id') and reference['ref_message_id']!=pending.get('message_id')):
                return None
            plan['accepted_yield'] = pending['rate']
            return order
        if order.get('last_proposer') != party:
            return None
        prefix = 'counter_' if sent else ''
        if f.get(prefix+'yield_pct') is None or (plan['rate'] is not None and
                not _num_close(plan['rate'], f.get(prefix+'yield_pct'), tol=0)):
            return None
        if sent and (not order.get('firm_counter_yield_pct') and not f.get('counter_market_quote_id')
                     or f.get('counter_volume_wan') and plan['quantity'] > f['counter_volume_wan']):
            return None
    return order


def _partial_reply(state,message,text,reference):
    """只确认本次有效提议，裸确认不能回落到父单原量。"""
    if len(text)>90 or not any(o.get('pending_partial') for o in state['inquiries']):
        return None
    is_ack = _is_pure_ack(text)
    core = re.sub(r'^(?:(?:好的?|可以|行|ok+)[,，\s]*)?(?:确认|确定)?(?=成交|done)', '', text.strip(), flags=re.I)
    match = ORAL_DONE_RE.fullmatch(_strip_confirm_decor(core))
    if not (is_ack or match):
        return None
    mid = reference.get('ref_message_id')
    refs = _lot_reference_ids(message,reference)
    focus = state.get('conversation_focus') or {}
    members = [o for o in state['inquiries'] if o.get('pending_partial')
               and (_lot_is_referenced(o,refs) if refs else o['inquiry_id'] in (focus.get('ids') or ()))]
    if not members:
        return None
    if len(members)!=1:
        return {'invalid':True}
    order = members[0]
    pending = order['pending_partial']
    prompt = mid
    if not prompt:
        for previous in reversed(state.get('seen_message_ids',())[:-1]):
            source = state['sources'].get(previous) or {}
            if _is_consider_request(source.get('raw_text') or '') and not (
                    source.get('withdrawn') or source.get('invalid_terms')):
                continue
            prompt=previous
            break
    src = (state.get('sources') or {}).get(prompt) or {}
    if (pending.get('message_id')!=prompt or src.get('withdrawn') or src.get('invalid_terms')
            or not src.get('partial_take_proposal')):
        return {} if is_ack else {'invalid':True}
    amount = (match[1] or match[2]) if match else None
    if amount and not _num_close(parse_volume_expr(amount)[0],pending.get('quantity')):
        return {'invalid':True}
    return dict(name='',quantity=pending['quantity'],confirmed=True,rate=None,side=None,extra=False)


def _commit_sized_action(state,message,order,plan,deals,items,targets,intents):
    mid, iid = message['message_id'],order['inquiry_id']
    f = order['fields']
    qty = plan['quantity']
    if not plan['confirmed']:
        proposal = dict(quantity=qty,rate=plan['rate'],proposer='our' if message['message_direction']=='sent' else 'counter',
                        version=order['version'],message_id=mid)
        _invalidate_sized_proposal(state,order)
        order['pending_partial'] = proposal
        state['sources'][mid]['partial_take_proposal'] = proposal
        intents.append('PARTIAL_PROPOSAL')
    else:
        _emit_oral_done_deal(state,order,None,message,deals,items,message['raw_text'],
                             explicit_volume_wan=qty,proposal=f,
                             accepted_yield=plan.get('accepted_yield'))
        order.update(version=order.get('version',1)+1,updated_message_id=mid)
        order.pop('pending_partial',None)
        order.pop('has_pending_ask',None)
        order['source_message_ids'].append(mid)
        intents.append('MATCH_CONFIRM')
    targets.append(iid)
    _link_message_entity(state,mid,iid)


def _unique_priced_offer(state, message, reference, offers, action):
    """给定明确被引的多券表，独立价格只能在对侧可执行行情中精确选一档。"""
    token = action[1]
    if not token or not _EXPLICIT_VOL_UNIT_RE.search(action[3]):
        return None
    side = 'bid' if action[2].lower() in ('给你', 'gvn') else 'ofr'
    matched = []
    for q in offers:
        fields = q['fields']
        leg = (fields.get('market_prices') or {}).get(side) or {}
        if (q.get('message_direction') != 'received' or q.get('reference_only')
                or leg.get('risk') or leg.get('kind') not in (None, 'Y')):
            continue
        value = fields.get(side + '_yield_pct')
        if value is None:
            continue
        price = float(token.rstrip('%')) if '.' in token else resolve_shorthand_yield(token, value)
        if price is not None and _num_close(price, value):
            matched.append(q)
    if len(matched) != 1 or matched[0]['quote_id'] in _closed_quote_ids(state):
        return None
    quote = matched[0]
    qid = quote['quote_id']
    if _can_supplement_exercise(state, message, qid):
        return qid
    # 老接口允许两条消息同时缺时间。只允许显式引用在册的当前版本做询价，
    # 不按默认日期连接其他单据，也不授权成交或修改原挂单。
    origin = quote.get('updated_message_id') or quote.get('source_message_id')
    src = state['sources'].get(origin)
    if (src and origin == reference.get('ref_message_id') and origin != message['message_id']
            and not src.get('message_time') and not message.get('message_time')
            and state.get('business_date') == '1970-01-01' and origin in state['seen_message_ids']
            and not src.get('withdrawn') and not src.get('invalid_terms')
            and qid in (state['message_quote_links'].get(origin) or [])
            and not any(qid in (i.get('related_quote_ids') or ()) for i in state['inquiries'])):
        return qid
    return None


def _acceptance_scope_issue(state, message, reference, text):
    """拍板、动作加量和口头成交共用引用与多券范围校验。定向整组提议仍按原组校验。"""
    if (not _our_deal_word_direction(text) and not re.search(
            r'成交|拍板|(?<![a-z])(?:done|gvn|tkn)(?![a-z])', text, re.I)):
        return None
    if (_is_pure_ack(text) or CONDITIONAL_RE.search(text) or ACK_CTX_NEGATION_RE.search(text)
            or re.search(r'改|撤|更正|调整|取消|作废|另起|继续|再来|再出', text)):
        return None
    refs = _lot_reference_ids(message, reference)
    referenced = bool(reference.get('has_reference') or message.get('target_quote_id'))
    if referenced:
        failure = _spot_reference_failure(state, message, reference, text)
        if failure:
            return failure
        if _quote_reference_conflict(state, message, reference, text, accepting=True):
            return 'REFERENCE_TARGET_CONFLICT'
    focus = state.get('conversation_focus') or {}
    ids = refs if referenced else set(focus.get('ids') or ()) if focus.get('stage') == 'quote' else set()
    if len(ids) < 2:
        return None
    # 同一轮可能同时挂接询价编号和其报价编号。只数真正的独立报价。
    offers = [q for q in state['quotes'] if q['quote_id'] in ids and q.get('status') == 'active']
    if len(offers) < 2 or not any(q.get('independent_market') for q in offers):
        return None
    if (BATCH_TAKE_RE.search(text) or _collective_instruction(text)
            or _match_explicit_bonds_in_text(state, text)[0] or _bond_mention_starts(text, state)):
        return None
    if referenced and message.get('message_direction') == 'sent':
        action = _QUOTED_TAKE.fullmatch(text)
        if action:
            if not action[1]:
                return 'UNBOUND_TAKE'
            selected = _unique_priced_offer(state, message, reference, offers, action)
            if selected:
                reference['resolved_offer_id'] = selected
                return None
    if not referenced and (len(_pending_batch(state, refs, False)) > 1
                           or _supplemented_offer_for_action(state, message, text)
                           or ids == set(state.get('recent_directed_quote_ids') or ())):
        return None
    return 'AMBIGUOUS_BATCH_TARGET'


def _route_spot_edit(state, message, reference, text, intents, deals, changes, items, targets, issues, gates, attr,
                     quotes, quote_targets):
    """处理明确的主动改单。其他动作继续交原有报价、议价和正式单据分支。"""
    if message.get('conversation_type')=='group':
        return False
    mid = str(message['message_id'])
    focus = state.get('conversation_focus') or {}
    def hold(reason):
        if reason!='NO_ACTION' and not any(e.get('code')==reason for e in issues):
            issues.append({'message_id':mid,'code':reason})
        intents.append('CHAT')
        gates.append('DEAL_LOCKED' if focus.get('stage')=='deal' else 'NO_TARGET')
        attr.append(('UNRESOLVED','修改未生效，缺少有效目标、条件或存在明确冲突'))
        state['sources'][mid]['invalid_terms']=True
        if reason in ('DEAL_AMEND_TARGET_CONFLICT','AMBIGUOUS_BATCH_TARGET','AMBIGUOUS_INQUIRY_TARGET'):
            state['sources'][mid]['missing_edit_target']=True
        return True
    scope_issue = _acceptance_scope_issue(state, message, reference, text)
    if scope_issue == 'UNBOUND_TAKE':
        # 没有券或价格的承接意向不绑定单据，也不失效原始盘口。
        intents.append('CHAT')
        return True
    if scope_issue:
        return hold(scope_issue)
    if (focus.get('stage')=='reference' and not reference['has_reference'] and not message.get('target_quote_id')
            and not _TICKET_AGREEMENT.search(text) and not _NEW_TRADE_RE.search(text)
            and re.search(r'改|撤|取消|换户|更正|加量|减量|变更|调整|作废|(?:账户|产品|户名)[为是：:]',text)):
        # 参考资料没有可修改的订单。旧量校验、改户、撤单也必须先过这一层。
        anchors = _match_explicit_bonds_in_text(state,text)[0]
        if len(anchors)!=1:
            return hold('MISSING_ORDER_TARGET')
    if len(text)<=160 and (_REFUSED_TERMS_RE.search(text) or re.match(
            r'(?:先|暂时|现在)?(?:不行|不可以|不做|不要|不能成交|不给|撤掉|算了|做不了|拿不了|不接受|等一?下|'
            r'我(?:再)?(?:问|看|确认)(?:问|看|一下)?(?:再说|再定)?)',text.strip())):
        refs = _lot_reference_ids(message,reference)
        for candidate in state['inquiries']:
            proposal=candidate.get('pending_partial')
            if not proposal or not (_lot_is_referenced(candidate,refs) if refs else
                                    candidate['inquiry_id'] in (focus.get('ids') or ())):
                continue
            _invalidate_sized_proposal(state,candidate)
    sized = spot_sized_action(text) or _partial_reply(state,message,text,reference)
    if sized and (state.get('inquiries') or sized.get('extra')):
        if CONDITIONAL_RE.search(text) or ACK_CTX_NEGATION_RE.search(text) or QUESTION_MARKER_RE.search(text):
            return hold('NO_ACTION')
        order = _sized_acceptance_target(state,message,reference,sized)
        if order is None:
            return hold('DEAL_VOLUME_CONFLICT')
        _commit_sized_action(state,message,order,sized,deals,items,targets,intents)
        attr.append(('L2_REPLY_REFERENCE' if reference['has_reference'] else 'L5_TEMPORAL_FOCUS',
                     '独立新成交，原成交不变' if sized.get('extra') else '按本轮明确承接数量处理'))
        gates.append('SIZED_ACCEPTANCE')
        return True
    editing = re.search(r'改|撤|更正|取消|作废|增加|减少|调整|变更',text)
    if not reference['has_reference'] and not message.get('target_quote_id') and focus.get('stage')=='inquiry':
        active = [o for o in _active_inquiries(state) if not _is_focus_closed(state,o)]
        if len(active)>1 and re.fullmatch(r'改[到成为]?\s*\d{3,5}',text) and not re.search('00$',text):
            return hold('AMBIGUOUS_INQUIRY_TARGET')
        take = re.fullmatch(r'我\s*(买|收|卖|出)\s*'+_SPOT_SIZE_EXPR,text,re.I)
        if take and message.get('message_direction')=='sent':
            expected = 'bid' if take[1] in ('买','收') else 'ofr'
            if any(o['inquiry_id'] in focus['ids'] and o['fields'].get('our_direction') not in (None,expected)
                   and o['fields'].get('our_direction_source')!='default_bid' for o in active):
                return hold('AMBIGUOUS_INQUIRY_TARGET')
    if editing and (reference['has_reference'] or message.get('target_quote_id')):
        conflict = _spot_reference_failure(state,message,reference,text)
        if conflict:
            return hold(conflict)
    numbered = re.fullmatch(
        r'\s*(第\s*(?:[一二三四五六七八九]|\d{1,2})\s*(?:笔|条|单))\s*(?:补充?|加上)\s*'
        r'约定号\s*[:：]?\s*【?([A-Za-z0-9]{1,24})】?\s*[,，;；]\s*((?:(?:本方|我方|对方|对手方)?'
        r'(?:产品户?|户名|账户)?)?(?:改|更正|换).+)',text)
    if numbered:
        label = re.sub(r'\s+','',numbered[1])
        selection = _reply_deals(state,message) if reference['has_reference'] else (
            [_deal_by_id(state,did) for did in focus.get('group_ids',())] if focus.get('stage')=='deal' else [])
        if (not selection or any(not row or not _deal_on_message_day(state,row,message) for row in selection)
                or len({row.get('source_message_id')for row in selection})!=1):
            return hold('DEAL_AMEND_TARGET_CONFLICT')
        wanted = _collective_count(label[1:-1])
        if not wanted or wanted>len(selection):
            return hold('DEAL_AMEND_TARGET_CONFLICT')
        row = selection[wanted-1]
        action = _deal_product_instruction(state,dict(message,target_quote_id=row['deal_id']),numbered[3])
        if (not action or action[0] is not row or not action[2]
                or row['fields'].get('agreement_no') not in (None,'',numbered[2])
                or any(d is not row and _deal_on_message_day(state,d,message)
                       and d['fields'].get('agreement_no')==numbered[2] for d in _live_deals(state))):
            return hold('DEAL_AMEND_TARGET_CONFLICT')
        props = {action[1]:action[2]}
        proof = _deal_products(message,props,row,issues)
        if issues or action[1] not in props:
            return hold('DEAL_AMEND_TARGET_CONFLICT')
        if _apply_deal_amendment(state,row,message,changes,agreement_no=numbered[2],
                                 product_evidence=proof,attribution_level='L2_REPLY_REFERENCE',**props):
            intents.append('DEAL_AMEND')
            deals.append(copy.deepcopy(row))
            items.append(copy.deepcopy(row))
        else:
            intents.append('ACK')
        gates.append('COLLECTIVE_INSTRUCTION')
        attr.append(('L2_REPLY_REFERENCE','按成交原组行序补约定号与产品'))
        return True
    agreement = re.fullmatch(
        r'(?:把|将)?(?:原|之前|之前的|原先的|原来)(?:约定号)?\s*([A-Za-z0-9]{1,24})\s*(?:那|这)?'
        r'(?:笔|张|单)(?:成交)?(?:的)?\s*((?:成交)?(?:数量|量|金额|清算|交割)?(?:修改|改|更正|调整).+)',text)
    if agreement and state.get('deals'):
        matching = [d for d in _live_deals(state) if _deal_on_message_day(state,d,message)
                    and d['fields'].get('agreement_no')==agreement[1]]
        if len(matching)!=1 or (reference['has_reference'] and matching[0] not in _reply_deals(state,message)):
            return hold('DEAL_AMEND_TARGET_CONFLICT')
        message = dict(message,target_quote_id=matching[0]['deal_id'])
        text = agreement[2]
        if not spot_edit_program(text):
            return hold('DEAL_AMEND_TARGET_CONFLICT')
    if editing and re.search(r'价格?|收益率',text) and not reference['has_reference']:
        direction = re.search(r'(?<![a-z])(bid|ofr|offer)(?![a-z])',text,re.I)
        if direction and focus.get('stage')=='inquiry':
            side = 'bid' if direction[1].lower()=='bid' else 'ofr'
            if message.get('message_direction')=='received':
                side = 'ofr' if side=='bid' else 'bid'
            if any(q['inquiry_id'] in focus['ids'] and q['fields'].get('our_direction') not in (None,side)
                   and q['fields'].get('our_direction_source')!='default_bid' for q in state['inquiries']):
                return hold('REFERENCE_TARGET_CONFLICT')
    # 先识别双值换量，原量是校验字段，不能当作简称或价格。
    if editing:
        protected, anchors = _quantity_view(state,text)
        if (anchors == [] and not re.search('改券|简称|更正券名|补充券码|另起|新报',text)
                and re.search(r'量|面值|面额|金额|价格?|收益率|改[为到成至]?\s*[\d.]',text)):
            # 补名由同券校验负责。首行新报价的续行更正交给原逐行解析，不得借此切到旧单。
            if '\n' not in text and _BOND_IDENTITY_CHANGE.match(text):
                return False
            head, sep, tail = text.partition('\n')
            if (sep and not reference['has_reference'] and not message.get('target_quote_id')
                    and _EXPLICIT_QUOTE_DIR_RE.search(text) and re.search(r'\d+\.\d+', head)
                    and not re.search(r'改|更正|调整|变更', head)
                    and not _match_explicit_bonds_in_text(state, text)[0]):
                stated = {head[a:b].upper() for a, b in _instrument_spans(head)}
                if stated and all(tail[a:b].upper() in stated for a, b in _instrument_spans(tail)):
                    return False
            return hold('BOND_IDENTITY_CONFLICT')
        if _quantity_replacement(protected.strip()):
            return False
    extra_supply = not issues and _extra_supply_plan(state, message, reference, text)
    plan = extra_supply or spot_edit_program(text)
    if editing or extra_supply:
        market = _edit_market_order(state,message,reference,text,plan,quotes,quote_targets,changes)
        if market is False:
            return hold('REFERENCE_TARGET_CONFLICT')
        if market:
            intents.append('COUNTER_QUOTE' if quotes else 'ACK')
            attr.append(('L2_REPLY_REFERENCE' if reference.get('has_reference') else 'L5_TEMPORAL_FOCUS',
                         '更新当前报价档位，不改变询价与成交'))
            return True
    if not plan:
        return False
    if plan.get('blocked'):
        return hold(plan['blocked'])
    if (not reference['has_reference'] and not message.get('target_quote_id')
            and not plan.get('kind') and not plan.get('exclude') and len(plan['clauses'])==1
            and not plan['clauses'][0]['name'] and not plan['clauses'][0].get('all')
            and re.fullmatch(r'改(?:为|成)?\s*\d[\d,，.]*',text)
            and any((state['sources'].get(q)or{}).get('missing_edit_target')
                    for q in state.get('seen_message_ids',())[-2:-1])):
        return hold('DEAL_AMEND_TARGET_CONFLICT')
    # 已经逐句验过单位、分项和增减量时，不再用旧整句正则把它们解析成无效价格或日期。
    whole_group = any(x.get('all') for x in plan['clauses'])
    if (whole_group and not plan['exclude'] and len(plan['clauses']) == 1
            and plan['clauses'][0]['field']=='settlement_raw' and _collective_instruction(text)):
        return False
    if not focus and not reference['has_reference'] and not message.get('target_quote_id') and not plan['kind']:
        return False
    stage,pool = _spot_edit_scope(state,message,reference,plan)
    if stage=='quote' or plan['kind']=='quote':
        return False
    if not pool or (plan['kind'] and plan['kind']!=stage):
        return hold('DEAL_AMEND_TARGET_CONFLICT' if plan['kind']=='deal' else 'AMBIGUOUS_INQUIRY_TARGET')
    if whole_group and (len(pool)<2 or issues):
        return hold('AMBIGUOUS_BATCH_TARGET')
    if stage=='inquiry' and message.get('message_direction')=='received' and any(
            q.get('counterparty_sender_id') and q['counterparty_sender_id']!=message.get('sender_id') for q in pool):
        return hold('REFERENCE_TARGET_CONFLICT')
    ops = _spot_edit_values(state,message,plan,stage,pool)
    if not ops:
        return hold('AMBIGUOUS_BATCH_TARGET' if len(pool)>1 or plan['exclude'] else 'DEAL_VOLUME_CONFLICT')
    level = 'L2_REPLY_REFERENCE' if reference['has_reference'] or message.get('target_quote_id') else 'L5_TEMPORAL_FOCUS'
    for row,props in ops:
        if props.get('cancel'):
            _withdraw_deal(state,row,mid,targets)
            intents.append('CANCEL')
        elif stage=='deal':
            if not _apply_deal_amendment(state,row,message,changes,attribution_level=level,**props):
                continue
            intents.append('DEAL_AMEND')
        else:
            changed=False
            for k,v in props.items():
                if k!='volume_parts_wan':
                    changed |= _revise_order_term(state,message,row,k,v,level,changes,parts=props.get('volume_parts_wan'))
            if changed:
                _link_message_entity(state,mid,row['inquiry_id'])
                targets.append(row['inquiry_id'])
                _set_focus(state,row['inquiry_id'])
                intents.append('MODIFY')
                items.append(copy.deepcopy(row))
            continue
        deals.append(copy.deepcopy(row))
        items.append(copy.deepcopy(row))
        if row.get('inquiry_id') and _deal_on_message_day(state,row,message):
            targets.append(row['inquiry_id'])
    if not intents:
        intents.append('ACK')
    if len(deals)>1:
        state['sources'][mid]['group_revision_ids']=[x['deal_id'] for x in deals]
    state['sources'][mid]['scoped_change'] = True
    state['sources'][mid]['edit_ranges']=[
        [item['start'],item['end'],item['target_ids'],item['field']] for item in plan['clauses']
    ] + plan.get('protected',[])
    gates.append('CANCEL' if 'CANCEL' in intents else 'COLLECTIVE_INSTRUCTION')
    attr.append((level,'按引用及当前业务阶段定位，逐项核验修改范围'))
    return True


def _collective_instruction(raw):
    """只接整句明确的复数指令。范围词本身不改变交易意图。"""
    compact = re.sub(r'\s+', '', raw)
    if _COLLECTIVE_PARTIAL_RE.search(compact) and _COLLECTIVE_ACTION_RE.search(compact):
        return 'partial', None, '', ''
    if len(raw) > 260 or '\n' in raw:
        return None
    text = _strip_confirm_decor(_ack_core(raw))
    text = _COLLECTIVE_LEAD_ACK_RE.sub('', text)
    shared = re.fullmatch(r'(?:这)?([两俩一二三四五六七八九十]|[1-9]\d?)(?:笔|单|只|个)(一共|合计|总共|各|每笔)(?:改为|改成)?(.+)', compact)
    if shared:
        count = _collective_count(shared[1])
        if shared[2] in ('各', '每笔'):
            return 'volume_wan', count, '', parse_single_volume(shared[3])
        return 'partial', count, '', ''
    if not re.search(r'都|全|均|所有|all', text, re.I):
        return None
    compact = re.sub(r'\s+', '', text)
    match = _COLLECTIVE_SCOPE_RE.match(compact)
    if not match:
        return ('done', None, '', '') if re.fullmatch(r'(?:成交了?|done)all', compact, re.I) else None
    count = _collective_count(match['count'])
    kind = match['kind'] or ''
    body = (match['field'] or '') + compact[match.end():]
    body = re.sub(r'^(数量|量|金额|清算|交割)(?:都|全都|全部)', r'\1', body)
    if not body:
        return ('accept', count, kind, '') if compact.lower() in ('all', '全部', '全') else None
    if _COLLECTIVE_DONE_RE.fullmatch(body):
        return 'done', count, kind, ''
    if _COLLECTIVE_TAKE_RE.fullmatch(body):
        # “可以”只是语气，方向只看其后的动作词。
        return 'accept', count, kind, re.sub(r'^可以', '', body)
    if _COLLECTIVE_CANCEL_RE.fullmatch(body):
        return 'cancel', count, kind, ''
    # 对范围不明的限制词和问句不能拆掉半句后回退到单笔询价或最后一张成交。
    if (QUESTION_MARKER_RE.search(text) or _PRODUCT_AMEND_NON_ASSERTIVE.search(text)
            or CONDITIONAL_RE.search(text) or _AMEND_REFUSAL.search(text)
            or re.search(r'除|但|部分|另外|其中|合计|一共|总共|暂缓|先别|都不|全部不', text)):
        return ('hold', count, kind, '') if re.search(r'改|换|成交|done|清算|交割|明天|今天', body, re.I) else None
    done = re.fullmatch(r'(?:确认)?(?:done|成交了?|成了)[,，:：]*(.+?)|(.+?)[,，:：]*(?:done|成交了?|成了)', body, re.I)
    clear = re.fullmatch(
        r'(?:统一)?(?:改|更改|修改|更正|调整)?(?:清算|交割|结算)?(?:时间|日期|日)?'
        r'(?:改|更改|修改|更正|调整)?(?:为|成|到|至|是|按|走)?(?:[:：])?'
        r'((?:今天|今日|明天|明日)(?:\+\d{1,2})?|[Tt]?\+\d{1,2}|'
        r'(?:\d{4}[-/.])?\d{1,2}[./月-]\d{1,2}日?(?:\+\d{1,2})?|\d{4}\+\d{1,2})'
        r'(?:清算|交割|结算|做)?(?:吧|哈|啦)?', (done[1] or done[2]) if done else body,
    )
    if clear:
        token = clear[1].replace('明日', '明天').replace('今日', '今天').upper()
        if token in ('明天', '今天'):
            token += '+0'
        # 单独的小数可能是收益率，不从裸价推断交割日期。
        if re.fullmatch(r'\d{1,2}\.\d{1,2}', token) and not re.search(r'交割|清算|结算', body):
            return 'invalid', count, kind, ''
        return 'settle_done' if done else 'settlement_raw', count, kind, token
    if done:
        return 'invalid', count, kind, ''
    if _PRODUCT_CHANGE_RE.search(body):
        amount = _COLLECTIVE_QTY_RE.fullmatch(body)
        if amount and (re.search('量|面值|金额', body) or _EXPLICIT_VOL_UNIT_RE.search(amount[1])):
            return 'volume_wan', count, kind, parse_single_volume(amount[1])
        ex = re.fullmatch(r'(?:行权|到期)?(?:修改|更改|变更|改|更正|调整)(?:为|成)?(行权|到期)', body)
        if ex:
            return 'exercise_flag', count, kind, ex[1]
        if _PRODUCT_LABEL_RE.search(body):
            return 'product', count, kind, body
        return 'invalid', count, kind, ''
    if re.search(r'成交|done|(?:^|各)\d+(?:\.\d+)?(?:kw?|ed?|w|千万|亿元?|万元?)$', body, re.I):
        return 'invalid', count, kind, ''
    return None


def _collective_targets(state, message, reference):
    """先用明确引用。否则只看相邻的同批单据或同一人连续点名的交易。"""
    if reference.get('diverged'):
        return '', []
    if reference.get('has_reference') or message.get('target_quote_id'):
        deals = _reply_deals(state, message)
        if deals:
            return 'deal', deals
        refs = _lot_reference_ids(message, reference)
        orders = [q for q in state['inquiries'] if _lot_is_referenced(q, refs)]
        return 'order', orders
    by_id = {d['deal_id']: d for d in state.get('deals', ())}
    focus = state.get('conversation_focus') or {}
    original_group = focus.get('group_ids') or []
    if focus.get('stage') == 'deal' and len(original_group)>1 and focus.get('business_date')==_business_date(message):
        active = [by_id[i] for i in original_group if i in by_id and by_id[i].get('status') in ('matched','confirmed')]
        if len(active)!=len(original_group):
            return '',[]
        return 'deal',active
    orders = {q['inquiry_id']: q for q in state['inquiries']}
    now = _message_epoch_hours(message.get('message_time'))
    group = []
    domain = ''
    speaker = None
    for mid in reversed(state['seen_message_ids'][:-1]):
        src = state['sources'].get(mid) or {}
        sender = (src.get('message_direction'), src.get('sender_id'))
        if not src or src.get('withdrawn') or (speaker and speaker != sender):
            break
        if sender[0] == message.get('message_direction') and sender[1] and sender[1] != message.get('sender_id'):
            break
        if src.get('dialog_signature') and src['dialog_signature'] != _dialog_signature(message):
            break
        when = _message_epoch_hours(src.get('message_time'))
        if (now is None) != (when is None):
            break
        if now is not None and (not 0 <= round((now - when) * 3600, 6) <= 300
                                or _business_date(src) != _business_date(message)):
            break
        linked = state['message_quote_links'].get(mid) or ()
        drows = [by_id[k] for k in linked if k in by_id]
        irows = [orders[k] for k in linked if k in orders]
        if drows:
            if any(not _deal_on_message_day(state, d, message) or d.get('status') not in ('matched', 'confirmed')
                   for d in drows):
                return '', []
            if any(q['inquiry_id'] not in {d.get('inquiry_id') for d in drows} for q in irows):
                break
            kind, batch = 'deal', drows
        elif irows:
            if any(q.get('updated_message_id') != mid for q in irows):
                break
            kind, batch = 'order', irows
        else:
            break
        if group and (kind != domain or len(batch) > 1):
            break
        if kind == 'deal' and len(batch) == 1 and src.get('single_trade_id') != drows[0]['deal_id']:
            # 较早的流程没有单笔确认标记。只认原确认链末端，不把询价关联、改量或普通应答当作成交。
            only = drows[0]
            chain = _deal_chain(only)
            if (not chain or chain[-1].get('message_id') != mid
                    or set(linked).difference({only['deal_id'], only.get('inquiry_id')})):
                break
        if any(row in group for row in batch):
            break
        domain, speaker = kind, sender
        group[:0] = batch
        if len(batch) > 1 or src.get('has_reference'):
            break
    return domain, group


def _collective_deal_changes(state, message, targets, field, value, issues):
    """整组先校验，再逐笔调用普通改单。共享同一询价的不同成交可各自调整。"""
    changes = []
    for deal in targets:
        fields = deal['fields']
        if field == 'product':
            action = _deal_product_instruction(state, dict(message, target_quote_id=deal['deal_id']), value)
            if not action or action[0] is not deal or not action[2]:
                return []
            delta = {action[1]: action[2]}
            proof = _deal_products(message, delta, deal, issues)
            if not delta or issues:
                return []
        else:
            delta, proof = {field: value}, None
        if field == 'volume_wan':
            if (not value or not _valid_trade_size(value)
                    or any(len(fields.get(k) or ()) > 1 for k in ('account_allocations', 'counterparty_account_allocations'))):
                return []
        changes.append((deal, delta, proof))
    return changes


def _revise_order_term(state, message, order, key, value, level, amendments, *, token=None, parts=None):
    """单笔量变和整组变更复用询价版本、剩余量及修订记录。"""
    f = order['fields']
    if f.get(key) == value and not (parts and len(parts) > 1):
        return False
    before = copy.deepcopy(f)
    f[key] = value
    if key == 'settlement_raw':
        enrich_delivery_date_fields(f, message.get('message_time'))
    elif key == 'exercise_flag':
        f.update(exercise_type=value, is_exercise=value == '行权')
    else:
        own = key == 'volume_wan'
        speaker = 'our' if own else 'counter'
        _set_size_parts(f, parts, '' if own else 'counter_')
        if own:
            f['remaining_volume_wan'] = max(0, value - (f.get('filled_volume_wan') or 0))
        order.update(last_proposer=speaker, last_vol_proposer=speaker)
        if not (token and own and order.get('status') == 'inquiring'):
            order['status'] = 'negotiating'
        order.pop('limited_size_offer', None)
        order.pop('has_pending_ask', None)
    mid = message['message_id']
    order['source_message_ids'].append(mid)
    order.update(version=order['version'] + 1, updated_message_id=mid, updated_turn_seq=state['turn_seq'],
                 updated_epoch_hours=_message_epoch_hours(message.get('message_time')))
    _enrich_inquiry_bid_ofr_highlight(order)
    _record_amendment(state, amendments, target_type='inquiry', entity=order,
                      before_fields=before, after_fields=f, attribution_level=level,
                      raw_tokens={key: (token, None)} if token else {}, message_id=mid)
    return True


def _align_oral_done(state, inq, is_sent, amount):
    """口头成交逐笔对齐被接受的整组价量。分笔成交不改变原询价总额。"""
    f = inq['fields']
    if _align_accepted_price(f, from_counter=is_sent):
        echo = not is_sent and _active_echo_terms(state, inq)
        accepted = amount if amount is not None else f.get('counter_volume_wan' if is_sent or echo else 'volume_wan')
        if accepted is not None:
            if is_sent or echo:
                f['volume_wan'] = accepted
                f['remaining_volume_wan'] = max(0, accepted - (f.get('filled_volume_wan') or 0))
            if not is_sent:
                f['counter_volume_wan'] = accepted
        inq['last_proposer'] = 'counter' if is_sent else 'our'
    _enrich_inquiry_bid_ofr_highlight(inq)


def _collective_action(state, message, reference, raw, *, intents, deal_results, amendment_results,
                       current_items, target_ids, target_quote_ids, issues, gates, attribution, quote_results=None):
    cmd = _collective_instruction(raw)
    if not cmd:
        return False
    if message.get('conversation_type') == 'group':
        gates.append('GROUP_COLLECTIVE_BLOCKED')
        attribution.append(('UNRESOLVED', '群聊不执行整组指令，未修改状态或成交'))
        intents.append('CHAT')
        return True
    field, count, kind, value = cmd
    mid = message['message_id']
    quoted = bool(reference.get('has_reference') or message.get('target_quote_id'))
    level = 'L2_REPLY_REFERENCE' if quoted else 'L5_TEMPORAL_FOCUS'

    def reject(code='AMBIGUOUS_BATCH_TARGET'):
        if code and not issues:
            issues.append({'message_id': mid, 'code': code})
        attribution.append(('UNRESOLVED', '整组指向或条件未明确，未修改单笔或创建成交'))
        gates.append('NO_TARGET' if code else 'HOLD_CHAT')
        intents.append('CHAT')
        return True

    if field == 'hold':
        return reject(None)
    if field == 'partial':
        return reject()
    if field == 'invalid':
        return reject('DEAL_AMEND_TARGET_CONFLICT')
    if field in ('settlement_raw', 'settle_done') and not resolve_delivery_date(value, message.get('message_time')):
        return reject('DEAL_AMEND_TARGET_CONFLICT')
    domain, batch = _collective_targets(state, message, reference)
    sent = message.get('message_direction') == 'sent'
    if field == 'accept' and not sent and not value and len(batch) == 1 and domain == 'order':
        # 只有一笔在谈时保留对手全额接受的单笔语义。
        return False
    if field == 'accept' and sent and BATCH_TAKE_RE.search(_ack_core(raw)):
        # 仍由已有的报价承接分支处理分组行情，不能在这里放大为正式成交。
        return False
    if field == 'accept' and sent and not batch and domain != 'deal':
        refs = _lot_reference_ids(message, reference)
        quotes = _batch_take_targets(state, message, raw, refs, quoted)
        buy = not re.match('给你|gvn|given', value, re.I)
        side = 'ofr' if buy else 'bid'
        if (len(quotes) < 2 or (count and len(quotes) != count)
                or any(row['fields'].get('quote_side') != side or row.get('message_direction') != 'received'
                       or _blocked_price_leg(row, side, issues) for row in quotes)):
            return reject()
        if not _take_quote_group(state, quotes, message, 'bid' if buy else 'ofr', current_items,
                                 target_ids, target_quote_ids, issues):
            return reject()
        intents.append('MATCH_CONFIRM')
        gates.append('COLLECTIVE_INSTRUCTION')
        attribution.append((level, f'逐笔承接本组 {len(target_ids)} 笔对手报价'))
        return True
    if (len(batch) < 2 or (count and len(batch) != count) or issues
            or (kind.startswith('成交') and domain != 'deal') or (kind.startswith('询价') and domain != 'order')):
        return reject()
    if domain == 'deal':
        if field in ('done', 'accept'):
            return reject(None)
        if field == 'cancel':
            for deal in batch:
                _withdraw_deal(state, deal, mid, target_ids)
                deal_results.append(copy.deepcopy(deal))
                current_items.append(copy.deepcopy(deal))
            intents.append('CANCEL')
            attribution.append((level, f'逐笔撤销本组 {len(batch)} 笔成交'))
            gates.append('COLLECTIVE_INSTRUCTION')
            return True
        if field == 'settle_done':
            field = 'settlement_raw'
        changes = _collective_deal_changes(state, message, batch, field, value, issues)
        if not changes:
            return reject('DEAL_AMEND_TARGET_CONFLICT')
        for deal, terms, proof in changes:
            if _apply_deal_amendment(state, deal, message, amendment_results, attribution_level=level,
                                     product_evidence=proof, **terms):
                deal_results.append(copy.deepcopy(deal))
                current_items.append(copy.deepcopy(deal))
            _link_message_entity(state, mid, deal['deal_id'])
            if deal.get('inquiry_id'):
                target_ids.append(deal['inquiry_id'])
        intents.append('DEAL_AMEND' if deal_results else 'CHAT')
        if deal_results:
            state['sources'][mid]['group_revision_ids'] = [d['deal_id'] for d in deal_results]
        attribution.append((level, f'核对本组 {len(batch)} 笔成交，沿用原编号，修改 {len(deal_results)} 笔'))
    else:
        speaker = 'our' if sent else 'counter'
        prefix = 'counter_' if sent else ''
        if any(_is_focus_closed(state, q) or not _inquiry_on_message_day(state, q, message)
               or (not sent and q.get('counterparty_sender_id') and q['counterparty_sender_id'] != message.get('sender_id'))
               for q in batch):
            return reject()
        if field == 'cancel':
            if not _withdraw_matched_before_cancel(state, batch, mid, deal_results):
                return reject('DEAL_VOLUME_CONFLICT')
            for q in batch:
                q.update(status='cancelled', version=q['version'] + 1, updated_message_id=mid)
                if state.get('focus_inquiry_id') == q['inquiry_id']:
                    _set_focus(state, None)
                target_ids.append(q['inquiry_id'])
                _link_message_entity(state, mid, q['inquiry_id'])
                for quote in state.get('quotes', ()):
                    if quote.get('status') == 'active' and quote['quote_id'] in (q.get('related_quote_ids') or ()):
                        _cancel_active_quote(state, quote, mid, quote_results if quote_results is not None else [],
                                             target_quote_ids)
                current_items.append(copy.deepcopy(q))
            state['recent_batch_inquiry_ids'] = []
            intents.append('CANCEL')
            attribution.append((level, f'逐笔撤销本组 {len(batch)} 笔在谈询价'))
        elif field in ('done', 'settle_done', 'accept'):
            side = None
            if field == 'accept' and value:
                buy = not re.match('给你|gvn|given', value, re.I)
                side = 'bid' if buy == sent else 'ofr'
            if any(q.get('last_proposer') != ('counter' if sent else 'our') or q.get('has_pending_ask')
                   or q['fields'].get('our_direction') not in ('bid', 'ofr')
                   or (side and side != q['fields']['our_direction'])
                   or q['fields'].get('our_direction_source') == 'default_bid'
                   or not any(q['fields'].get(prefix + key) is not None for key in _OFFER_PRICE_KEYS)
                   for q in batch):
                return reject()
            for q in batch:
                f = q['fields']
                proposal = copy.deepcopy(f)
                if field == 'settle_done':
                    f['settlement_raw'] = value
                    enrich_delivery_date_fields(f, message.get('message_time'))
                _align_oral_done(state, q, sent, None)
                if field == 'accept':
                    q.update(status='matched', last_proposer=speaker)
                else:
                    _emit_oral_done_deal(state, q, state['bond_anchors'].get(_field_anchor_key(state, f)), message,
                                         deal_results, current_items, raw, proposal=proposal)
                q.pop('has_pending_ask', None)
                q['updated_message_id'] = mid
                q['updated_turn_seq'] = state['turn_seq']
                q['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time'))
                q['version'] += 1
                q['source_message_ids'].append(mid)
                _enrich_inquiry_bid_ofr_highlight(q)
                current_items.append(copy.deepcopy(q))
                target_ids.append(q['inquiry_id'])
                _link_message_entity(state, mid, q['inquiry_id'])
            state['recent_batch_inquiry_ids'] = list(target_ids) if field == 'accept' else []
            if field == 'accept':
                _set_focus(state, target_ids[-1])
            intents.append('MATCH_CONFIRM')
            attribution.append((level, f'逐笔确认本组 {len(batch)} 笔询价'))
        elif field in ('settlement_raw', 'volume_wan', 'exercise_flag'):
            if not value:
                return reject()
            key = 'counter_volume_wan' if field == 'volume_wan' and not sent else field
            for q in batch:
                target_ids.append(q['inquiry_id'])
                _link_message_entity(state, mid, q['inquiry_id'])
                if _revise_order_term(state, message, q, key, value, level, amendment_results):
                    current_items.append(copy.deepcopy(q))
            intents.append('MODIFY' if current_items else 'CHAT')
            attribution.append((level, f'处理本组 {len(batch)} 笔在谈询价，不新增成交'))
        else:
            return reject()
    gates.append('COLLECTIVE_INSTRUCTION')
    return True
