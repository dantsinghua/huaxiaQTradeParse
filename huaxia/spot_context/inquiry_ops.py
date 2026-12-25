"""现券上下文引擎：询价修订记录、模糊询价关联、分档与对手定向承接工具。"""
from __future__ import annotations

import copy
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        ACK_CTX_NEGATION_RE, BOND_CODE_FULL_RE, BOND_STRUCTURED_NAME_PAT, CONDITIONAL_RE, COUNTER_MARKET_FIELDS,
        QUESTION_MARKER_RE, SETTLEMENT_DATE_TOKEN_RE, SETTLEMENT_TOKEN_RE, _COUNTER_DIRECTED_TAIL_DECOR_RE,
        _EXPLICIT_QUOTE_DIR_RE, _EXPLICIT_VOL_UNIT_RE, _LOT_ACTION_RE, _OFFER_PRICE_KEYS, _RELAYED_SIZE,
        _SPOT_SIZE_EXPR, _inquiry_matches_bond, _is_trial_price, _matches_anchor, _parse_single_quote_segment,
        _set_size_parts, _strip_confirm_decor, classify_bond_category, enrich_delivery_date_fields,
        parse_amount_expression, parse_single_volume, resolve_shorthand_yield, split_code_market,
        strip_broker_decor,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _alloc_id, _bond_key, _business_date, _closed_quote_ids, _deal_by_id,
        _deal_on_message_day, _deal_revision, _detect_direction, _enrich_inquiry_bid_ofr_highlight, _im_parties,
        _inquiry_on_message_day, _is_focus_closed, _link_message_entity, _message_epoch_hours, _num_close,
        _quote_fields_for_inquiry, _same_recent_dialog, _set_focus, _stamp_counter_market, _upsert_bond_anchor,
    )
    from huaxia.spot_context.reference_ctx import (
        _ack_core, _classify_speech_act, _is_consider_request, _is_decor_only, _is_partial_element_ack,
        _is_pure_ack, _lot_is_referenced, _our_deal_word_direction, _source_bond_keys,
    )

def _get_active_fuzzy_inquiry(state: dict) -> dict | None:
    fid = state.get('active_fuzzy_inquiry_id')
    if not fid:
        return None
    for fz in reversed(state.get('fuzzy_inquiries', [])):
        if fz.get('fuzzy_inquiry_id') == fid and fz.get('status') not in ('cancelled', 'expired'):
            return fz
    return None


def _fuzzy_category_matches(fuzzy_cat: str | None, q_fields: dict) -> bool:
    if not fuzzy_cat or fuzzy_cat == 'ALL':
        return True
    b_cat = classify_bond_category(q_fields.get('bond_name'), q_fields.get('bond_code'))
    b_name = str(q_fields.get('bond_name') or '')
    if fuzzy_cat == '二永':
        return b_cat == '二永' or any(k in b_name for k in ('二级', '永续', 'TLAC'))
    if fuzzy_cat == 'CD':
        return b_cat == 'CD'
    if fuzzy_cat == 'MTN':
        return b_cat == 'MTN'
    if fuzzy_cat == 'PPN':
        return b_cat == 'PPN'
    if fuzzy_cat == 'SCP':
        return b_cat == 'SCP'
    if fuzzy_cat == '科创':
        return '科创' in b_name or bool(re.search(r'K\d', b_name))
    if fuzzy_cat in ('城投', 'CREDIT'):
        return b_cat in ('MTN', 'PPN', 'SCP', 'CREDIT')
    if fuzzy_cat == '商金':
        return '银行' in b_name and b_cat not in ('二永', 'CD')
    return True


def _link_inquiry_to_fuzzy_if_candidate(state: dict, inq: dict, bkey: str) -> str | None:
    """若新建具体单券询价命中的债券属于某笔活跃模糊询盘的候选报价池（或匹配当前模糊询盘品种），自动建立父子溯源关联。"""
    quotes_by_id = {q['quote_id']: q for q in state.get('quotes', [])}
    for fz in reversed(state.get('fuzzy_inquiries', [])):
        if fz.get('status') in ('cancelled', 'expired'):
            continue
        matched_cand_qid = None
        for cqid in reversed(fz.get('candidate_quote_ids', [])):
            cq = quotes_by_id.get(cqid)
            if cq and _bond_key(cq['fields'].get('bond_code'), cq['fields'].get('bond_name')) == bkey:
                matched_cand_qid = cqid
                break
        if matched_cand_qid or (
            fz.get('fuzzy_inquiry_id') == state.get('active_fuzzy_inquiry_id')
            and _fuzzy_category_matches(fz['fields'].get('category'), inq['fields'])
        ):
            fid = fz['fuzzy_inquiry_id']
            inq['parent_fuzzy_inquiry_id'] = fid
            inq['fields']['parent_fuzzy_inquiry_id'] = fid
            if matched_cand_qid and matched_cand_qid not in inq['related_quote_ids']:
                inq['related_quote_ids'].insert(0, matched_cand_qid)
                cq = quotes_by_id.get(matched_cand_qid)
                if cq:
                    our_d = inq['fields'].get('our_direction')
                    if our_d not in ('bid', 'ofr'):
                        cq_side = cq['fields'].get('quote_side')
                        our_d = 'bid' if cq_side == 'ofr' else ('ofr' if cq_side == 'bid' else None)
                    if our_d in ('bid', 'ofr'):
                        if inq['fields'].get('counter_yield_pct') is None:
                            inq['fields']['counter_yield_pct'] = cq['fields'].get('ofr_yield_pct') if our_d == 'bid' else cq['fields'].get('bid_yield_pct')
                        if inq['fields'].get('counter_volume_wan') is None:
                            inq['fields']['counter_volume_wan'] = cq['fields'].get('ofr_volume_wan') if our_d == 'bid' else cq['fields'].get('bid_volume_wan')
            if inq['inquiry_id'] not in fz.setdefault('derived_inquiry_ids', []):
                fz['derived_inquiry_ids'].append(inq['inquiry_id'])
            fz['status'] = 'selected'
            return fid
    return None


def _record_amendment(
    state: dict,
    amendment_list: list[dict],
    *,
    target_type: str,
    entity: dict,
    before_fields: dict,
    after_fields: dict,
    attribution_level: str,
    raw_tokens: dict[str, tuple[str | None, str | None]],
    message_id: str,
) -> None:
    inquiry_keys = (
        'yield_pct',
        'net_price',
        'full_price',
        'volume_wan',
        'our_direction',
        'settlement_raw',
        'our_account_raw',
        'counter_yield_pct',
        'counter_net_price',
        'counter_full_price',
        'counter_volume_wan',
    )
    quote_keys = (
        'bid_yield_pct',
        'ofr_yield_pct',
        'net_price',
        'full_price',
        'bid_volume_wan',
        'ofr_volume_wan',
        'settlement_raw',
    )
    deal_keys = (
        'agreement_no',
        'volume_wan',
        'settlement_raw',
        'clearing_time',
        'counterparty_name',
        'our_account_raw',
        'counterparty_account_raw',
        'account_allocations',
        'unassigned_account_allocations',
        'counterparty_account_allocations',
        'seller_raw',
        'buyer_raw',
        'exercise_flag',
        'exercise_type',
        'is_exercise',
    )
    if target_type == 'quote':
        tracked_keys = quote_keys
    elif target_type == 'deal':
        # 已有成交价不属于可改字段。只记录同笔确认首次补齐的价型，操作为 set。
        tracked_keys = deal_keys + tuple(
            k for k in _OFFER_PRICE_KEYS
            if before_fields.get(k) is None and after_fields.get(k) is not None
        )
        if before_fields.get('settlement_raw') == after_fields.get('settlement_raw'):
            tracked_keys += ('delivery_date',)
        if before_fields.get('volume_parts_wan') or after_fields.get('volume_parts_wan'):
            tracked_keys += ('volume_parts_wan',)
    else:
        tracked_keys = inquiry_keys
    ops = []
    for k in tracked_keys:
        old_v = before_fields.get(k)
        new_v = after_fields.get(k)
        if old_v == new_v or new_v is None:
            continue
        # 仅当此前已有值发生变更，或本轮是针对已存在询价补充/调整关键价量户名时计入修改操作
        if old_v is None and k in ('counter_yield_pct', 'counter_volume_wan', 'our_direction'):
            continue
        delta = None
        unit = ''
        if k.endswith('yield_pct'):
            unit = '%'
            if isinstance(old_v, (int, float)) and isinstance(new_v, (int, float)):
                delta = round((new_v - old_v) * 100.0, 4)  # 以 bp 表示变动
        elif k.endswith('volume_wan'):
            unit = '万元'
            if isinstance(old_v, (int, float)) and isinstance(new_v, (int, float)):
                delta = round(new_v - old_v, 4)
        elif k in ('net_price', 'full_price', 'counter_net_price', 'counter_full_price'):
            unit = '元'
            if isinstance(old_v, (int, float)) and isinstance(new_v, (int, float)):
                delta = round(new_v - old_v, 4)
        raw_tok, notation = raw_tokens.get(k, (None, None))
        ops.append({
            'field': k,
            'operation': 'set' if old_v is None else 'modify',
            'old_value': old_v,
            'new_value': new_v,
            'delta': delta,
            'delta_unit': 'bp' if k.endswith('yield_pct') and delta is not None else (unit if delta is not None else None),
            'unit': unit,
            'raw_token': raw_tok,
            'price_notation': notation,
        })
    if not ops:
        return
    if target_type in ('quote', 'inquiry') and any(
            op['operation'] == 'modify' and op['field'] != 'our_account_raw' for op in ops):
        entity['terms_changed_message_id'] = message_id
    am_id = _alloc_id(state, 'amendment', 'sam')
    amendment = {
        'amendment_id': am_id,
        'target_type': target_type,
        'inquiry_id': entity.get('inquiry_id'),
        'quote_id': entity.get('quote_id') or (entity.get('related_quote_ids') or [None])[-1],
        'bond_code': after_fields.get('bond_code'),
        'bond_name': after_fields.get('bond_name'),
        'base_version': max(1, entity.get('version', 1) - 1),
        'version': entity.get('version', 1),
        'attribution_level': attribution_level,
        'source_message_id': message_id,
        'operations': ops,
        'before_fields': {k: before_fields.get(k) for k in tracked_keys if k in before_fields or k in after_fields},
        'after_fields': {k: after_fields.get(k) for k in tracked_keys if k in before_fields or k in after_fields},
    }
    if target_type == 'deal':
        amendment['deal_id'] = entity.get('deal_id')
        amendment['source_turn'] = state.get('turn_seq')
        for op in ops:
            ev = (entity.get('product_evidence') or {}).get(op['field'])
            if ev and ev.get('source_message_id') == message_id:
                op.update({k: ev[k] for k in ('raw_token', 'match_source', 'product_id', 'score', 'start', 'end') if k in ev})
        entity['last_revision'] = _deal_revision(amendment)
    amendment_list.append(amendment)


def _indistinguishable_offer(state: dict, selected: dict, *, is_sent: bool) -> bool:
    """无引用的成交确认不能只靠消息先后区分两笔完全相同的有效提议。"""
    keys = ('counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan') if is_sent else (
        'yield_pct', 'net_price', 'full_price', 'volume_wan',
    )
    f = selected['fields']
    if not any(f.get(k) is not None for k in keys[:-1]) or not f.get(keys[-1]):
        return False
    return any(
        i is not selected and not _is_focus_closed(state, i)
        and i.get('status') == selected.get('status')
        and i.get('last_proposer') == selected.get('last_proposer')
        and all(i['fields'].get(k) == f.get(k) for k in ('our_direction', *keys))
        for i in _active_inquiries(state)
    )


def _pending_batch(state: dict, refs: set[str], referenced: bool) -> list[dict]:
    """只有同一批仍未结案且未被新业务打断的询价，才能共享无指向的确认。"""
    ids = set(state.get('recent_batch_inquiry_ids') or [])
    if len(ids) < 2:
        return []
    group = [
        i for i in state['inquiries']
        if i['inquiry_id'] in ids and not _is_focus_closed(state, i) and i.get('status') == 'matched'
    ]
    if referenced:
        return [i for i in group if _lot_is_referenced(i, refs)]
    if len(group) < 2 or state.get('focus_inquiry_id') not in ids:
        return []
    latest = max(int(i.get('updated_turn_seq') or 0) for i in state['inquiries'])
    if any(i.get('updated_turn_seq') != latest for i in group):
        return []
    if latest <= int(state.get('last_closed_turn_seq') or 0) or latest < int(state.get('focus_quote_turn') or 0):
        return []
    return group


def _short_quote_lots(text: str) -> tuple[list[tuple[str, dict]], set[str]]:
    """只预识别同一条消息中逐行点券、方向明确且价量齐全的独立报价。"""
    quotes: list[tuple[str, dict]] = []
    seen: set[str] = set()
    repeated: set[str] = set()
    if '\n' not in text:
        return quotes, repeated
    for line in text.splitlines():
        if not _EXPLICIT_QUOTE_DIR_RE.search(line) or _LOT_ACTION_RE.search(line):
            continue
        if QUESTION_MARKER_RE.search(line) or CONDITIONAL_RE.search(line):
            continue
        q, tail = _parse_single_quote_segment(line, assume_market=True)
        if not q or tail or q.get('quote_side') not in ('bid', 'ofr') or not q.get('volume_wan'):
            continue
        if all(q.get(k) is None for k in ('yield_pct', 'net_price', 'full_price')):
            continue
        key = _bond_key(q.get('bond_code'), q.get('bond_name'))
        if key == 'UNKNOWN':
            continue
        if key in seen:
            repeated.add(key)
        seen.add(key)
        quotes.append((line, q))
    return quotes, repeated


def _lot_anchor(anchor: dict, quote: dict) -> dict:
    """同券只共享标的属性，价量和关联编号按选中的那一档读取。"""
    qf = _quote_fields_for_inquiry(quote)
    return {
        **anchor,
        **{k: qf.get(k) for k in ('bid_yield_pct', 'ofr_yield_pct', 'bid_volume_wan', 'ofr_volume_wan', 'net_price', 'full_price')},
        'last_quote_id': quote['quote_id'],
        'book_source': quote.get('message_direction'),
        'last_yield_pct': qf.get('yield_pct'),
        'latest_quote_yield_pct': qf.get('yield_pct'),
        'latest_quote_bid_pct': qf.get('bid_yield_pct'),
        'latest_quote_ofr_pct': qf.get('ofr_yield_pct'),
    }


def _ticket_inquiry_price_matches(fields, prices):
    """回单可补缺价。已有同型价格须由同一侧完整命中，不跨侧拼接或绕过冲突。"""
    common = [(key, price) for key, price in zip(_OFFER_PRICE_KEYS, prices)
              if price is not None and (fields.get(key) is not None or fields.get('counter_' + key) is not None)]
    return bool(common) and any(
        all(_num_close(fields.get(prefix + key), price) for key, price in common)
        for prefix in ('', 'counter_')
    )


def _inquiry_lot(candidates, refs, side, prices, volume, *, counter=False, ticket=False):
    """同券先按引用限域，再用方向、价格和明确报量消歧。数量只作同档证据。"""
    if refs:
        candidates = [i for i in candidates if _lot_is_referenced(i, refs)]
        if len(candidates) == 1 and not ticket:
            return candidates[0]
    if side:
        candidates = [i for i in candidates if i['fields'].get('our_direction') == side]
    has_price = any(p is not None for p in prices)
    if has_price:
        keys = ('yield_pct', 'net_price', 'full_price')
        def price_matches(i):
            f = i['fields']
            if ticket:
                return _ticket_inquiry_price_matches(f, prices)
            prefix = 'counter_' if counter or all(f.get(k) is None for k in keys) else ''
            return all(p is None or _num_close(f.get(prefix + k), p) for k, p in zip(keys, prices))
        candidates = [i for i in candidates if price_matches(i)]
    if volume is not None:
        def amount(i):
            f = i['fields']
            if ticket and f.get('volume_wan') is None:
                return f.get('counter_volume_wan')
            return f.get('counter_volume_wan' if counter else 'volume_wan')
        exact = [i for i in candidates if _num_close(amount(i), volume)]
        if exact:
            candidates = exact
    return candidates[0] if len(candidates) == 1 else None


def _deal_term_followup(state, message, text):
    """同人紧接唯一成交复述原量，或为缺量的口头成交补量、清算。只记录线索，正式回单才核量。"""
    mids = state.get('seen_message_ids') or []
    if len(mids) < 2 or message.get('conversation_type') == 'group' or state['sources'][mids[-1]].get('has_reference'):
        return None
    prior = state['sources'].get(mids[-2]) or {}
    pending = prior.get('pending_ticket_terms') or {}
    did = prior.get('single_trade_id') or pending.get('deal_id')
    if not did or prior.get('message_direction') != message.get('message_direction'):
        return None
    token = _ack_core(text).strip(' ,，。!！~～')
    deal = _deal_by_id(state, did)
    if (not deal or not _deal_on_message_day(state, deal, message)
            or not _same_recent_dialog(prior, message)):
        return None
    gap = _message_epoch_hours(message['message_time']) - _message_epoch_hours(prior['message_time'])
    if round(gap * 3600, 6) > 10:
        return None
    f = deal['fields']
    # 量与清算常连续补发。没有改口动作时仅展示所属成交，不覆盖已确认的事实。
    terms = SETTLEMENT_TOKEN_RE.search(token) or SETTLEMENT_DATE_TOKEN_RE.search(token)
    if terms:
        rest = (token[:terms.start()] + ' ' + token[terms.end():]).strip(' ，,。!！')
        if rest and re.fullmatch(rf'(?:量|面值|面额)?\s*{_SPOT_SIZE_EXPR}', rest, re.I):
            count = parse_amount_expression(re.sub(r'^(?:量|面值|面额)\s*','',rest),domain='spot')[0]
            if count:
                return did,'DEAL_TERMS_REVIEW','收到数量与清算，缺少明确改口，沿用原成交要素'
    quantity = parse_single_volume(token) if re.fullmatch(
        r'(?:[1-9]\d{3,5}|\d+(?:\.\d+)?\s*(?:kw?|ed?|w|千万|亿元?|万元?))', token, re.I,
    ) else None
    repeated = quantity and _num_close(quantity, f.get('volume_wan'), tol=0)
    missing_size = (deal.get('status') == 'matched' and deal.get('confirmation_stage') == 'oral_done'
                    and f.get('volume_wan') is None)
    if quantity and 'volume_wan' not in pending and (repeated or missing_size):
        supplement = {'volume_wan': quantity}
    elif (quantity and f.get('volume_wan') and not repeated and _EXPLICIT_VOL_UNIT_RE.search(token)
          and not state.get('focus_inquiry_id')):
        return did,'DEAL_TERMS_REVIEW','所报量与原成交量不同，未授权修改原量'
    elif ('+' in token and _EXPLICIT_VOL_UNIT_RE.search(token) and not state.get('focus_inquiry_id')
          and re.fullmatch(r'[\d.,，＋+万千亿kwe元\s]+',token,re.I)):
        return did,'DEAL_TERMS_REVIEW','成交后分项合计待核，未授权修改原量'
    elif 'settlement_raw' not in pending and (
            SETTLEMENT_DATE_TOKEN_RE.fullmatch(token) or SETTLEMENT_TOKEN_RE.fullmatch(token)):
        supplement = {'settlement_raw': token}
    else:
        return None
    state['sources'][mids[-1]].update(
        pending_ticket_terms={**pending, 'deal_id': did, **supplement}, dialog_signature=prior['dialog_signature'])
    if repeated:
        return did, 'DEAL_VOLUME_ECHO', '复述原数量，未改量或重复核销'
    return did, 'PENDING_TICKET_TERMS', '收到补量或清算线索，等正式回单核对，未改在谈询价'


def _continues_size_reply(state, message, mid, start, end):
    """对方连续分句时，仅允许同人紧接的一条衔接语。问句、撤销、改口、其他标的均打断。"""
    lead = state['sources'].get(mid) or {}
    when = _message_epoch_hours(lead.get('message_time'))
    if (when is None or not start <= when <= end or round((end - when) * 3600, 6) > 10
            or not _same_recent_dialog(lead, message)
            or lead.get('message_direction') != 'received' or not lead.get('sender_id')
            or lead['sender_id'] != message.get('sender_id') or lead.get('has_reference')
            or lead.get('withdrawn') or state['message_quote_links'].get(mid)):
        return False
    text = _strip_confirm_decor(_ack_core(lead.get('raw_text') or ''))
    # 只接受完整的可供量引导语，避免「卖完了」「今天有事」等因单个动词误命中。
    if (not text or len(text) > 12 or _is_pure_ack(text) or _is_partial_element_ack(text)
            or _classify_speech_act(text, False)[0] or _source_bond_keys(state, mid, lead)):
        return False
    return bool(re.fullmatch(
        r'(?:我|我们|他|对方|客户)?(?:这边|那边|这里|手里)?'
        r'(?:现在|目前|最多|大概|大约|那|但|但是)?(?:还|只|就|再|也|都|才|先)?(?:能|可以|可)?'
        r'(?:(?:有|出|卖|给|供|剩|余)(?:到|点|一些|一点|量|数量|规模|额度|的量)?'
        r'|数量|规模|额度|合计|一共|总共|最多)(?:是|有|为|了|的|吧|啊|哈|呀)?[：:]?', text,
    ))


def _counter_accepts_quoted_size(state, message, inquiry, fields, quantity):
    """对方复述本方挂单后明确要其中一部分。只补协商价，不制造新的买卖盘口或成交。"""
    text = _strip_confirm_decor(message.get('raw_text') or '')
    our = fields.get('our_direction')
    opposite = {'bid': 'ofr', 'ofr': 'bid'}.get(our)
    if (not opposite or message.get('message_direction') != 'received' or message.get('conversation_type') == 'group'
            or _our_deal_word_direction(text) != opposite or not re.search(r'\d', text)
            or re.search(r'不|没|别|若|问|吗|么|[?？\n]', text) or CONDITIONAL_RE.search(text) or _is_trial_price(text)
            or not inquiry.get('created_by_our') or inquiry.get('has_pending_ask')
            or fields.get('our_direction_source') == 'default_bid' or _is_focus_closed(state, inquiry)
            or inquiry.get('status') not in ('inquiring', 'negotiating')
            or not fields.get('yield_pct') or not 0 < quantity <= (fields.get('volume_wan') or 0)
            or fields.get('filled_volume_wan') or fields.get('net_price') is not None or fields.get('full_price') is not None
            or any(fields.get('counter_' + k) is not None for k in _OFFER_PRICE_KEYS)):
        return False
    qid = fields.get('counter_market_quote_id')
    mids = state.get('seen_message_ids') or []
    if (len(mids) < 2 or fields.get('counter_market_source_message_id') != mids[-2]
            or not qid or qid not in (inquiry.get('related_quote_ids') or ()) or qid in _closed_quote_ids(state)
            or fields.get('counter_market_quote_side') != our
            or not _num_close(fields['yield_pct'], fields.get('counter_market_' + our + '_yield_pct'))
            or not _num_close(quantity, fields.get('counter_market_' + our + '_volume_wan'))):
        return False
    previous = (state.get('sources') or {}).get(mids[-2]) or {}
    posted = _message_epoch_hours(previous.get('message_time'))
    now = _message_epoch_hours(message.get('message_time'))
    if (previous.get('message_direction') != 'received' or previous.get('sender_id') != message.get('sender_id')
            or previous.get('withdrawn') or _business_date(previous) != _business_date(message)
            or posted is None or now is None or not 0 <= now - posted <= 300/3600):
        return False
    return not any(other is not inquiry and not _is_focus_closed(state, other)
                   and _inquiry_matches_bond(other, fields.get('bond_code'), fields.get('bond_name'), fields.get('market'))
                   for other in _active_inquiries(state))


def _recent_negotiation_reply(state, inquiry):
    focus = state.get('conversation_focus') or {}
    if focus and (focus.get('stage')!='inquiry' or focus.get('ids')!=[inquiry['inquiry_id']]):
        return False
    last = (state.get('seen_message_ids') or [])[-3:-1]
    iid = inquiry.get('updated_message_id')
    if not last or iid not in last:
        return False
    if iid!=last[-1]:
        step = state['sources'].get(last[-1]) or {}
        if not _is_pure_ack(step.get('raw_text') or '') or step.get('withdrawn'):
            return False
    return not any(other is not inquiry and not _is_focus_closed(state,other)
                   and _matches_anchor(other,inquiry['fields']) for other in _active_inquiries(state))


def _price_for_counter_size(state, message, inquiry, fields, raw_volume):
    """只把本笔刚报的收益率用于对方纯补量的议价展示，不确认成交或填正式行情。"""
    if message.get('message_direction')!='received' or not raw_volume or message.get('conversation_type')=='group':
        return None
    raw = _strip_confirm_decor(_ack_core(message.get('raw_text', '')))
    if raw != raw_volume:
        # 只接受对当前询价的陈述性单一补量。让价格与报量分别保留自己的证据，
        # 不使数量上限或复述变成成交授权。
        ref = (state.get('sources') or {}).get(inquiry.get('updated_message_id')) or {}
        relay = _RELAYED_SIZE.match(raw)
        if relay:
            # 转述只接受本轮本方挂量以内的明确可供量，不能从别家、已成交或待询记录承价。
            size = parse_single_volume(raw_volume)
            if (not size or size>(fields.get('volume_wan') or 0) or inquiry.get('has_pending_ask')
                    or inquiry.get('counterparty_sender_id') not in (None,message.get('sender_id'))):
                return None
            raw = raw[relay.end():]
        if (state.get('focus_inquiry_id')!=inquiry['inquiry_id'] or inquiry.get('source_withdrawn')
                or not inquiry.get('created_by_our') or inquiry.get('last_proposer')!='our'
                or _is_focus_closed(state,inquiry) or fields.get('our_direction_source')=='default_bid'
                or fields.get('our_direction') not in ('bid','ofr') or not fields.get('yield_pct')
                or fields.get('filled_volume_wan') or inquiry.get('firm_counter_yield_pct') is not None
                or any(fields.get(k) is not None for k in (
                    'counter_yield_pct','counter_net_price','counter_full_price','net_price','full_price'))
                or ref.get('message_direction')!='sent' or ref.get('withdrawn') or ref.get('reference_price_only')
                or not _same_recent_dialog(ref,message) or not _recent_negotiation_reply(state,inquiry)
                or CONDITIONAL_RE.search(raw) or ACK_CTX_NEGATION_RE.search(raw) or QUESTION_MARKER_RE.search(raw)
                or not re.fullmatch(
                    r'(?:这笔|这只|这个|那笔|这边|单笔|量|数量|可以|有(?:一个|个|一笔)?|一笔|一共|总共|共|合计|全部|全|都|就|给|您|老板|最多|能|先|只|仅|剩(?:下|个)?|还|暂时|目前|手上|做|出|[，,：: ]){0,8}'
                    + re.escape(raw_volume) + r'(?:吧|哈|哦|呢|的量?|整|一笔|都行|可以|先|给你|给您|出|做|可|了|左右|[，,。!！~～ ]){0,5}',raw,re.I)):
            return None
        return fields['yield_pct']
    iid = inquiry['inquiry_id']
    if (state.get('focus_inquiry_id') != iid or not inquiry.get('created_by_our')
            or inquiry.get('status') != 'inquiring' or inquiry.get('last_proposer') != 'our'
            or inquiry.get('has_pending_ask') or inquiry.get('related_quote_ids')
            or inquiry.get('firm_counter_yield_pct') is not None or _is_focus_closed(state, inquiry)
            or fields.get('filled_volume_wan') or not (fields.get('bond_code') or fields.get('bond_name'))
            or fields.get('our_price_form') != '收益率' or fields.get('yield_pct') is None
            or any(fields.get(k) is not None for k in (
                'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan',
                'volume_wan', 'net_price', 'full_price', 'counter_market_prices', *COUNTER_MARKET_FIELDS,
            ))):
        return None
    if ((not _im_parties(message) and message.get('counterparty_name') != fields.get('counterparty_institution_raw'))
            or str(message.get('source_account_id') or 'huaxia-spot-default') != state.get('source_account_id')
            or any(other is not inquiry and _inquiry_matches_bond(other, fields.get('bond_code'), fields.get('bond_name'))
                   and not _is_focus_closed(state, other) for other in _active_inquiries(state))):
        return None
    mid = inquiry.get('updated_message_id')
    recent = state.get('seen_message_ids') or []
    sources = state.get('sources') or {}
    prior = sources.get(mid) or {}
    if (mid not in recent[-3:-1] or prior.get('message_direction') != 'sent'
            or prior.get('withdrawn') or prior.get('reference_price_only') or prior.get('has_reference')
            or state.get('message_quote_links', {}).get(mid) != [iid]):
        return None
    start = _message_epoch_hours(prior.get('message_time'))
    end = _message_epoch_hours(message.get('message_time'))
    # 纯量没有明示价格和方向，只认五分钟内的直接答复，且不能跨日。
    if not _same_recent_dialog(prior, message):
        return None
    text = _ack_core(prior.get('raw_text') or '')
    if (fields.get('our_direction') not in ('bid', 'ofr')
            or _detect_direction(text, 'sent')[0] != fields.get('our_direction') or _is_trial_price(text)
            or ACK_CTX_NEGATION_RE.search(text) or CONDITIONAL_RE.search(text)
            or not any(_num_close(t, fields['yield_pct']) for t in re.findall(r'(?<![\d.])\d{1,2}\.\d+(?![\d.])', text))):
        return None
    if recent[-2] != mid and not _continues_size_reply(state, message, recent[-2], start, end):
        return None
    return fields['yield_pct']


def _market_observation(state, message, order, side, rate):
    """本方转述在谈券的对侧市场变动，只作参考，不能反转原询价或代替对手报盘。"""
    if (not order or not rate or message.get('message_direction') != 'sent'
            or message.get('conversation_type') == 'group' or _is_focus_closed(state, order)
            or not order.get('our_participated') or not _inquiry_on_message_day(state, order, message)
            or not re.fullmatch(r'(?:ofr|offer|bid)\s*(?:到|在)?\s*\d{2,4}(?:了|啦|咯)[啊哈呀!！~～。]*',
                                _ack_core(message.get('raw_text') or ''), re.I)):
        return False
    f = order['fields']
    qid = f.get('counter_market_quote_id')
    return bool(side in ('ofr', 'bid') and f.get('our_direction') == {'ofr': 'bid', 'bid': 'ofr'}[side]
                and f.get('our_direction_source') != 'default_bid' and f.get('counter_yield_pct') is not None
                and qid and qid in (order.get('related_quote_ids') or ()) and qid not in _closed_quote_ids(state)
                and f.get('counter_market_' + side + '_yield_pct') is not None)


def _reaffirmed_rate(state, message, order, tokens, anchor):
    """首个价还在问，次价明确报出并与前述同一只券的对侧行情吻合时，以次价为准。"""
    if (not order or len(tokens) != 2 or message.get('message_direction') != 'received'
            or message.get('conversation_type') == 'group' or _is_focus_closed(state, order)):
        return False
    txt = _ack_core(message.get('raw_text') or '')
    if (not re.fullmatch(r'[^\d\n]{0,10}(?:问|试|谈)[^\d\n]{0,8}\d{2,4}[\s,，。;；\u4e00-\u9fff]{1,10}'
                         r'\d{2,4}[^\d\n]{0,6}', txt)
            or re.search(r'不|没|要是|如果|还能|可能|或者|还是|估值|参考|净价|全价|万|亿|元|[kKwW]|利差', txt)
            or QUESTION_MARKER_RE.search(txt) or not re.search(r'了|现在|只能|确定|在报', txt)):
        return False
    second = resolve_shorthand_yield(tokens[1], anchor, max_bp_diff=18)
    for mid in reversed(state['seen_message_ids'][-6:-1]):
        src = state['sources'].get(mid) or {}
        note = src.get('observed_market')
        if note:
            return bool(note['inquiry_id'] == order['inquiry_id'] and _same_recent_dialog(src, message)
                        and note['yield_pct'] == second and note['side'] != order['fields'].get('our_direction'))
        if src.get('ignored_reason') or src.get('withdrawn') or state['message_quote_links'].get(mid):
            break
    return False


def _linked_price_reply(state, message, line, active, volume_reply):
    mids = state['seen_message_ids']
    if len(mids) < 2:
        return None
    source = state['sources'].get(mids[-2]) or {}
    if source.get('message_direction') != 'received' or not _same_recent_dialog(source, message):
        return None
    if volume_reply and message.get('message_direction') == 'received':
        iid = source.get('reaffirmed_inquiry_id')
        if iid and not (_detect_direction(line, 'received')[0] or ACK_CTX_NEGATION_RE.search(line)
                        or QUESTION_MARKER_RE.search(line) or CONDITIONAL_RE.search(line)):
            return next((i for i in active if i['inquiry_id'] == iid and i.get('updated_message_id') == mids[-2]
                         and not _is_focus_closed(state, i)), None)
    return None


def _priced_take_question(text):
    """只识别独立的带价点券问句。金额、条件、转发与其他券分别走原路径。"""
    if '点' not in text:
        return None
    core = _strip_confirm_decor(_ack_core(text)).strip('?？')
    address = r'(?:老板|老师|经理|领导|老哥|大哥|大姐|哥|姐|总|亲)'
    core = re.sub(r'^' + address + r'[\s,，]*|[\s,，?？]*' + address + r'[啊呀哈]*$', '', core).strip()
    m = re.fullmatch(r'(\d{2,4}|\d+\.\d+)%?\s*(可以|能|可否|能否|能不能|可不可以)?\s*点(吗|么|嘛|不|不点)?[啊呀哈]*', core)
    if m and (m[3] or m[2] in ('可否', '能否', '能不能', '可不可以') or re.search(r'[?？]', text)):
        return m[1]
    return None


def _priced_take_candidate(state, message, token):
    """在提问当轮锁定唯一对手卖盘，未匹配也留痕，禁止应答退回另一只待问券。"""
    matches = []
    for order in _active_inquiries(state):
        f = order['fields']
        rate = f.get('counter_yield_pct')
        if (not rate or f.get('our_direction') != 'bid' or _is_focus_closed(state, order)
                or f.get('our_direction_source') == 'default_bid'
                or not _num_close(order.get('firm_counter_yield_pct'), rate)
                or (order.get('counterparty_sender_id') and order['counterparty_sender_id'] != message.get('sender_id'))
                or not _inquiry_on_message_day(state, order, message)):
            continue
        asked = float(token) if '.' in token else resolve_shorthand_yield(token, rate)
        if _num_close(asked, rate):
            matches.append(order)
    if len(matches) == 1:
        order = matches[0]
        prior = state['sources'].get(order.get('updated_message_id')) or {}
        when = _message_epoch_hours(prior.get('message_time'))
        now = _message_epoch_hours(message.get('message_time'))
        if (when is not None and now is not None and 0 <= round((now - when) * 3600, 6) <= 300
                and order.get('last_proposer') == 'counter'
                and prior.get('message_direction') == 'received' and not prior.get('withdrawn')
                and prior.get('sender_id') == message.get('sender_id') and order['fields'].get('counter_volume_wan')):
            return order
    return None


def _priced_take_context(state):
    """最近一条有效上文。明确的其他业务、条件、话题切换都终止这次点券。"""
    for mid in reversed(state['seen_message_ids'][:-1]):
        src = state['sources'].get(mid) or {}
        if not src or src.get('ignored_reason') or src.get('withdrawn'):
            break
        if any(src.get(k) for k in ('priced_take_request', 'priced_take_confirmed', 'priced_take_blocked')):
            return src
        if src.get('priced_take_transparent'):
            continue
        raw = src.get('raw_text') or ''
        if src.get('has_reference') or not (_is_consider_request(raw) or _is_decor_only(raw)):
            break
    return {}


def _immediate_offer(state, message):
    """无引用的成交确认紧接异方完整单笔报价时，不能由更早的待问异券截走。"""
    mids = state['seen_message_ids']
    if len(mids) < 2 or not any(i.get('has_pending_ask') and not _is_focus_closed(state, i)
                               for i in _active_inquiries(state)):
        return None
    mid = mids[-2]
    src = state['sources'].get(mid) or {}
    if (not src or src.get('withdrawn') or src.get('ignored_reason') or src.get('has_reference')
            or src.get('message_direction') == message.get('message_direction')
            or _business_date(src) != _business_date(message)):
        return None
    t, now = _message_epoch_hours(src.get('message_time')), _message_epoch_hours(message.get('message_time'))
    if t is None or now is None or not 0 <= round((now - t) * 3600, 6) <= 300:
        return None
    text = _ack_core(src.get('raw_text') or '')
    if (QUESTION_MARKER_RE.search(text) or CONDITIONAL_RE.search(text)
            or ACK_CTX_NEGATION_RE.search(text) or _is_trial_price(text)):
        return None
    hits = [i for i in _active_inquiries(state) if i.get('updated_message_id') == mid
            and not _is_focus_closed(state, i)]
    if len(hits) != 1 or hits[0].get('has_pending_ask'):
        return None
    order = hits[0]
    fields = order['fields']
    own = src.get('message_direction') == 'sent'
    prefix = '' if own else 'counter_'
    if (not _indistinguishable_offer(state, order, is_sent=not own)
            and order.get('last_proposer') == ('our' if own else 'counter')
            and (order.get('created_message_id') == mid or order.get('status') == 'matched')
            and fields.get('our_direction') in ('bid', 'ofr') and fields.get('our_direction_source') != 'default_bid'
            and fields.get(prefix + 'volume_wan')
            and any(fields.get(prefix + k) is not None for k in _OFFER_PRICE_KEYS)):
        return order
    return None


def _deal_fallback_inquiry_candidates(state: dict, deal_dict: dict, deal_name_norm: str, norm_fn, message=None) -> list[dict]:
    """S6：成交单挂询价的保守回退候选。任一条件不满足就不算候选。"""
    def _strip_year(name: str) -> str:
        return re.sub(r'^\d{2}', '', name or '')

    deal_core = _strip_year(deal_name_norm)
    if len(deal_core) < 3 or deal_dict.get('yield_pct') is None or deal_dict.get('volume_wan') is None:
        return []
    deal_dir = deal_dict.get('our_direction')
    cands = []
    for inq in state.get('inquiries') or []:
        if inq.get('status') != 'matched' or _is_focus_closed(state, inq) or inq.get('source_withdrawn'):
            continue
        f = inq.get('fields') or {}
        if f.get('bond_code') or (message and not _inquiry_on_message_day(state, inq, message)):
            continue
        if f.get('market') and deal_dict.get('market') and f['market'] != deal_dict['market']:
            continue
        inq_norm = norm_fn(f.get('bond_name'))
        if not inq_norm or inq_norm == deal_name_norm or _strip_year(inq_norm) != deal_core:
            continue
        if not _ticket_inquiry_price_matches(f, tuple(deal_dict.get(k) for k in _OFFER_PRICE_KEYS)):
            continue
        vol_proposer = inq.get('last_vol_proposer') or inq.get('last_proposer')
        if vol_proposer == 'counter':
            inq_vol = f.get('counter_volume_wan') if f.get('counter_volume_wan') is not None else f.get('volume_wan')
        else:
            inq_vol = f.get('volume_wan') if f.get('volume_wan') is not None else f.get('counter_volume_wan')
        if not _num_close(inq_vol, deal_dict.get('volume_wan')) or f.get('filled_volume_wan'):
            continue
        if not deal_dir or deal_dir != f.get('our_direction'):
            continue
        cands.append(inq)
    return cands


def _same_bond_quote_recap(quotes, text):
    """首行无方向复述、次行同券同价且明确足量报盘。只由次行提供实际方向和对手量。"""
    if len(quotes) != 2:
        return False
    lines = [ln.strip() for ln in strip_broker_decor(text).splitlines() if ln.strip()]
    if len(lines) != 2 or not all(BOND_CODE_FULL_RE.search(ln) for ln in lines):
        return False
    first, offer = (q['fields'] for q in quotes)
    return (first.get('side_source') == 'default' and offer.get('side_source') == 'explicit'
            and all(first.get(k) and first[k] == offer.get(k) for k in ('bond_code', 'market', 'bond_name', 'yield_pct'))
            and 0 < (first.get('volume_wan') or 0) <= (offer.get('volume_wan') or 0)
            and not any(first.get(k) for k in ('rating_raw', 'tenor_raw', 'tags', 'has_trailing_phrase', 'market_prices'))
            and not _LOT_ACTION_RE.search(text) and not _detect_direction(lines[0], 'received')[1])


def _is_counter_directed_single_quote(state: dict, message: dict, mq: dict, remaining_utterance: str | None, *, wrapped=False) -> bool:
    """S2：对手发一只券、单边、写明出/卖/要/收且有价有量的单行推券，算定向提议。

    不建单的情形（K2 / RECEIVED_FALSE_INQUIRY 门禁）：我方发的、多券或编号批量、双边斜杠盘口、带估值/票面/评级等行情元数据、
    没有方向词、缺价或缺量、另有口语尾句、行情资料或非确定性提议。
    """
    if (message.get('message_direction') or 'received') != 'received' or message.get('conversation_type') == 'group':
        return False
    if mq.get('side_source') != 'explicit':
        return False
    side = mq.get('quote_side')
    if side not in ('bid', 'ofr'):
        return False
    y = mq.get('bid_yield_pct') if side == 'bid' else mq.get('ofr_yield_pct')
    v = mq.get('bid_volume_wan') if side == 'bid' else mq.get('ofr_volume_wan')
    other = 'ofr' if side == 'bid' else 'bid'
    if (sum(p is not None for p in (y, mq.get('net_price'), mq.get('full_price'))) != 1
            or not v or mq.get(other + '_yield_pct') is not None or mq.get(other + '_volume_wan') is not None
            or other in (mq.get('market_prices') or {}) or mq.get('has_trailing_phrase')):
        return False
    if any(mq.get(k) is not None for k in ('valuation_cnbd', 'valuation_csi', 'coupon_pct', 'rating_raw')):
        return False
    ev = str(message.get('raw_text') or mq.get('evidence_text') or '')
    if len([cell for cell in ev.split('\t') if cell.strip()]) >= 3:
        return False
    if mq.get('bond_name') and re.fullmatch(BOND_STRUCTURED_NAME_PAT, mq['bond_name']):
        ev = ev.replace(mq['bond_name'], ' ', 1)
    # 私聊单券、单边且量价完整的推券可用称呼开头、请示收尾。等待审批的条件句仍被拦截。
    if (re.search(r'老板|老师|请您|麻烦您', ev) and not re.search(r'审批|领导|等|待|先去|回头|如果|只有|只要|通过', ev)):
        ev = re.sub(r'请示[。!！~～\s]*$', '', ev)
    if ('/' in ev or re.search(r'中债|中证|估值|票面|久期|发行量|余额|到期日|行权日|出给|请示|参考|行情|报价表|暗盘|待定|暂不|不出|不收|不卖|不买|不要|你\s*(?:bid|ofr|offer)', ev, re.I)
            or QUESTION_MARKER_RE.search(ev) or CONDITIONAL_RE.search(ev)):
        return False
    if not wrapped and len([ln for ln in str(message.get('raw_text') or '').splitlines() if ln.strip()]) != 1:
        return False
    # 同行两券（两个不同券码）一律不建单，即使解析器只切出一条
    raw_codes = {c.upper() for c in re.findall(r'(?<![0-9A-Za-z])\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?(?![0-9]|\s*元)', str(message.get('raw_text') or ''), re.I)}
    if len({split_code_market(c)[0] for c in raw_codes}) >= 2:
        return False
    if remaining_utterance and not _COUNTER_DIRECTED_TAIL_DECOR_RE.fullmatch(remaining_utterance):
        return False
    if not (mq.get('bond_code') or mq.get('bond_name')):
        return False
    return True


def _open_counter_directed_inquiry(
    state: dict,
    q_entity: dict,
    anchor: dict | None,
    message: dict,
    current_items: list[dict],
    intents: list[str],
    target_inquiry_ids: list[str],
    attribution_records: list[tuple[str, str]],
) -> dict:
    """S2：按 FR-06.1 建单。对手出/卖→我方 bid；对手要/收→我方 ofr。对手价量照写，我方价量为空。"""
    mid = message['message_id']
    qf = q_entity.get('fields') or {}
    side = qf.get('quote_side')
    our_dir = 'bid' if side == 'ofr' else 'ofr'
    c_y = qf.get('ofr_yield_pct') if side == 'ofr' else qf.get('bid_yield_pct')
    c_v = qf.get('ofr_volume_wan') if side == 'ofr' else qf.get('bid_volume_wan')
    counter_form = '净价' if qf.get('net_price') is not None else '全价' if qf.get('full_price') is not None else '收益率'
    inq_id = _alloc_id(state, 'inquiry', 'si')
    inq = {
        'inquiry_id': inq_id,
        'business_quote_id': 'sqi-' + inq_id.split('-', 1)[1],
        'related_quote_ids': [q_entity['quote_id']],
        'version': 1,
        'status': 'negotiating',
        'created_by_our': False,
        'business_date': _business_date(message) if _business_date(message) != '1970-01-01' else state.get('business_date', '1970-01-01'),
        'created_message_id': mid,
        'updated_message_id': mid,
        'updated_turn_seq': state.get('turn_seq', 0),
        'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
        'source_message_ids': [mid],
        'counterparty_sender_id': message.get('sender_id'),
        'our_participated': False,
        'last_proposer': 'counter',
        'last_vol_proposer': 'counter',
        'firm_counter_yield_pct': c_y,
        'fields': {
            'bond_code': qf.get('bond_code'),
            'market': qf.get('market'),
            'bond_name': qf.get('bond_name'),
            'tenor_raw': qf.get('tenor_raw'),
            'our_direction': our_dir,
            'yield_pct': None,
            'counter_yield_pct': c_y,
            'volume_wan': None,
            'counter_volume_wan': c_v,
            'filled_volume_wan': 0.0,
            'remaining_volume_wan': None,
            'net_price': None,
            'full_price': None,
            'counter_net_price': qf.get('net_price'),
            'counter_full_price': qf.get('full_price'),
            'our_price_form': '收益率',
            'counter_price_form': counter_form,
            'exercise_flag': qf.get('exercise_flag'),
            'settlement_raw': qf.get('settlement_raw'),
            'our_account_raw': None,
            'account_allocations': [],
            'counterparty_institution_raw': message.get('counterparty_name'),
            'counterparty_institution_from_session': bool(message.get('counterparty_name')),
            'broker_raw': qf.get('broker_raw'),
            'price_notation': 'ABSOLUTE',
            'raw_price_token': qf.get('raw_price_token'),
            'anchor_yield_pct': c_y,
        },
    }
    enrich_delivery_date_fields(inq['fields'], message.get('message_time'))
    if side not in (qf.get('volume_lots') or {}):
        _set_size_parts(inq['fields'], qf.get(side + '_volume_parts_wan'), 'counter_')
    _stamp_counter_market(inq, q_entity, state)
    _enrich_inquiry_bid_ofr_highlight(inq)
    state['inquiries'].append(inq)
    _set_focus(state, inq_id)
    current_items.append(copy.deepcopy(inq))
    target_inquiry_ids.append(inq_id)
    _link_message_entity(state, mid, inq_id)
    _upsert_bond_anchor(
        state,
        bond_code=qf.get('bond_code'),
        market=qf.get('market'),
        bond_name=qf.get('bond_name'),
        inquiry_id=inq_id,
        message_id=mid,
    )
    if 'COUNTER_QUOTE' not in intents:
        intents.append('COUNTER_QUOTE')
    side_cn = '出' if side == 'ofr' else '要'
    attribution_records.append((
        'L1_EXPLICIT_BOND',
        f"对手单券单行定向报价（价+量+{side_cn}）建询价 {inq_id}，我方方向 {our_dir}",
    ))
    return inq
