"""现券上下文引擎：状态压缩淘汰、业务记录投影与输出格式化。"""
from __future__ import annotations

import copy
import json
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        ACK_CTX_NEGATION_RE, BOND_CODE_FULL_RE, CONDITIONAL_RE, NEW_BOND_NAME_RE, NEW_BOND_NAME_STOPWORDS,
        SETTLEMENT_DATE_TOKEN_RE, SETTLEMENT_TOKEN_RE, SPOT_INTENT_LABELS_CN, TENOR_TOKEN_RE, _ASK_BID_PRICE,
        _ASK_OFR_PRICE, _CHAIN_BROKER_STAGES, _CHAIN_ROBOT_STAGES, _COMPACT_DEAL_FIELD_KEYS,
        _EXPLICIT_QUOTE_DIR_RE, _OFFER_PRICE_KEYS, _RECEIPT_FIELD_KEYS, _SIZE_FIELD, _bond_name_matches,
        _inquiry_matches_bond, _named_bond_codes, amount_expression_spans, bond_name_parts,
        conversation_fingerprint, extract_price_form_token, norm_spot_text, pack_workflow_object,
        parse_amount_expression, restore_workflow_object, strip_broker_decor, strip_placeholder_noise,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _bond_key, _business_date, _deal_by_id, _deal_chain, _deal_revision,
        _detect_direction, _enrich_inquiry_bid_ofr_highlight, _inquiry_by_id, _is_focus_closed, _live_deals,
        _message_epoch_hours, _num_close,
    )
    from huaxia.spot_context.reference_ctx import _our_deal_word_direction
    from huaxia.spot_context.quote_ops import is_formatted_market_quote

def build_business_records(state: dict, current_mid=None) -> list[dict]:
    """汇总当前会话的活跃/近期询价记录与每只活跃债券锚点的最新有效盘口，避免堆叠历史旧盘口。"""
    records = []
    all_inqs = state.get('inquiries', [])
    active_inqs = [inq for inq in all_inqs if inq.get('status') not in ('cancelled', 'expired', 'filled')]
    terminal_inqs = [inq for inq in all_inqs if inq.get('status') in ('cancelled', 'expired', 'filled')][-8:]
    kept_inq_ids = {inq['inquiry_id'] for inq in [*active_inqs, *terminal_inqs]}
    for inq in all_inqs:
        if inq['inquiry_id'] not in kept_inq_ids:
            continue
        records.append({
            'record_id': inq['business_quote_id'],
            'entity_type': 'inquiry',
            'inquiry_id': inq['inquiry_id'],
            'related_quote_ids': list(inq.get('related_quote_ids', []))[-10:],
            'version': inq['version'],
            'status': inq['status'],
            'active': inq['status'] not in ('cancelled', 'expired'),
            'fields': copy.deepcopy(inq['fields']),
            'source_message_ids': list(inq.get('source_message_ids', []))[-12:],
        })
    # 历史只带最近的锚点，本轮新报的多券、多档须完整呈现。
    latest_quote_by_bkey: dict[str, dict] = {}
    for q in state.get('quotes', []):
        if q.get('status') != 'active':
            continue
        bk = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
        key = bk if bk != 'UNKNOWN' else q['quote_id']
        if key in latest_quote_by_bkey:
            del latest_quote_by_bkey[key]
        latest_quote_by_bkey[key] = q
    visible = {q['quote_id'] for q in list(latest_quote_by_bkey.values())[-33:]}
    for q in state.get('quotes', []):
        if q.get('status') != 'active':
            continue
        if q['quote_id'] not in visible and not (current_mid and q.get('source_message_id') == current_mid):
            continue
        records.append({
            'record_id': q['quote_id'],
            'entity_type': 'quote',
            'quote_id': q['quote_id'],
            'version': q['version'],
            'status': q['status'],
            'active': True,
            'fields': copy.deepcopy(q['fields']),
            'source_message_ids': list(q.get('source_message_ids', []))[-12:],
        })
    return records


def _receipt_snapshot(deal, mid, leg):
    """只读回执固定在核对当轮，后续修改和同消息其他交易不能改变其价量与产品。"""
    fields = deal.get('fields') or {}
    return {
        'deal_id': deal['deal_id'], 'original_deal_id': deal['deal_id'], 'version': deal.get('version', 1),
        'original_source_message_id': deal.get('source_message_id'), 'source_message_id': mid,
        'inquiry_id': deal.get('inquiry_id'), 'trade_day': deal.get('trade_day'), 'trade_time': deal.get('trade_time'),
        'status': 'confirmed', 'counts_as_deal': False, 'leg_no': leg,
        'fields': {k: fields[k] for k in _RECEIPT_FIELD_KEYS if fields.get(k) not in (None, '')},
    }


def _compact_deal_summary(deal: dict) -> dict:
    """高成交日超预算时，为较早的已完成成交保留紧凑身份摘要（支持查重、改成交定位与约定号冲突校验）。"""
    fields = deal.get('fields') or {}
    slim_fields = {
        k: fields[k] for k in _COMPACT_DEAL_FIELD_KEYS
        if fields.get(k) not in (None, '', [])
    }
    if fields.get('counterparty_from_session') is True:
        slim_fields['counterparty_from_session'] = True
    summary = {
        'deal_id': deal.get('deal_id'),
        'version': deal.get('version', 1),
        'status': deal.get('status'),
        'confirmation_stage': deal.get('confirmation_stage') or fields.get('confirmation_stage'),
        'fields': slim_fields,
    }
    for k in ('trade_day', 'trade_time', 'source_message_id', 'updated_message_id', 'inquiry_id', 'quote_id',
              'root_quote_key', 'source_quote_version', 'reserved_volume_wan', 'volume_revision_message_id',
              'last_revision', 'product_evidence', 'proposal_before_confirmation',
              'allocated_to_deal_ids', 'provisional_deal_id'):
        if deal.get(k):
            summary[k] = deal[k]
    if deal.get('counts_as_deal') is False:
        summary['counts_as_deal'] = False
    # 零核量表示汇总单只核对。省略零值会让旧状态的回退算法误扣整笔量。
    if deal.get('credited_volume_wan') is not None:
        summary['credited_volume_wan'] = deal['credited_volume_wan']
    chain = deal.get('confirmation_chain')
    if isinstance(chain, list) and chain:
        summary['confirmation_chain'] = [
            {key: c[key] for key in ('stage', 'message_id') if c.get(key)}
            for c in chain if isinstance(c, dict) and c.get('stage')
        ]
    return summary


def _strip_bond_anchor_aliases(state: dict) -> bool:
    """Level >= 2 压缩：剥离 bond_anchors 中可由规范 code/name 重建的 aliases 与空字段。"""
    changed = False
    anchors = state.get('bond_anchors')
    if not isinstance(anchors, dict):
        return False
    for k, anc in list(anchors.items()):
        if not isinstance(anc, dict):
            continue
        compact = {ak: av for ak, av in anc.items() if ak != 'aliases' and av is not None and av != []}
        if len(compact) < len(anc):
            anchors[k] = compact
            changed = True
    return changed


def _compaction_protected_deal_ids(state: dict) -> set[str]:
    """当日成交须能按约定号或四要素再定位，跨日后只额外保留未结案及待修改的成交。"""
    ids = {str(state[k]) for k in ('pending_deal_amend_id', 'amendment_receipt_id') if state.get(k)}
    latest = (state.get('seen_message_ids') or [None])[-1]
    current = (state.get('sources') or {}).get(latest) or {}
    today = _business_date(current) if current.get('message_time') else state.get('business_date')
    for d in state.get('deals') or []:
        day = d.get('trade_day')
        source = (state.get('sources') or {}).get(d.get('source_message_id')) or {}
        undated = not day and d.get('source_message_id') and not source.get('message_time')
        # 时间缺失不能证明已跨日。待中介单的在途确认也须保留至正式核量。
        pending = d.get('confirmation_stage') in _CHAIN_ROBOT_STAGES and not any(
            c.get('stage') in _CHAIN_BROKER_STAGES for c in _deal_chain(d))
        if d.get('deal_id') and (d.get('status') == 'matched' or (
                d.get('status') == 'confirmed' and (pending or undated or (day and (not today or day == today))))):
            ids.add(str(d['deal_id']))
    return ids


def _compaction_hot_deal_ids(state: dict, cur_k: str, cur_link_eids: set[str]) -> set[str]:
    """只对未闭环、待修改、本轮触达及近期确认的成交传递保护关联询价/行情/原文，避免单日上百笔已确认成交撑爆状态。"""
    hot = {str(state[k]) for k in ('pending_deal_amend_id', 'amendment_receipt_id') if state.get(k)}
    confirmed_ids: list[str] = []
    for d in state.get('deals') or []:
        did = str(d.get('deal_id') or '')
        if not did:
            continue
        if (d.get('status') == 'matched'
                or did in cur_link_eids
                or (cur_k and cur_k in (str(d.get('source_message_id') or ''), str(d.get('updated_message_id') or '')))):
            hot.add(did)
        elif d.get('status') == 'confirmed':
            confirmed_ids.append(did)
    hot.update(confirmed_ids[-10:])
    return hot


def _evict_deals(deals: list[dict], protected_ids: set[str], drop_n: int) -> list[dict]:
    """按优先级从旧到新淘汰 drop_n 笔成交：先撤销/作废，再已被中介成交单收口的，最后其他已确认的；受保护的不动。"""
    if drop_n <= 0:
        return list(deals)

    def _chain_closed(d: dict) -> bool:
        chain = d.get('confirmation_chain') or (d.get('fields') or {}).get('confirmation_chain') or []
        return any(isinstance(x, dict) and x.get('stage') == 'broker_ticket' for x in chain)

    def _rank(d: dict) -> int:
        if d.get('status') in ('withdrawn', 'cancelled'):
            return 0
        return 1 if _chain_closed(d) else 2

    order = sorted(
        (idx for idx, d in enumerate(deals) if str(d.get('deal_id')) not in protected_ids),
        key=lambda idx: (_rank(deals[idx]), idx),
    )
    drop = set(order[:drop_n])
    return [d for idx, d in enumerate(deals) if idx not in drop]


def _compact_spot_state(state: dict, current_mid: str | None = None, max_chars: int = 70000, *, for_wire=True) -> dict:
    """每轮归约末尾对 state 执行无损滑动窗口淘汰，100% 保留活跃询价、本轮/焦点目标及其关联锚点/报价，严格满足 Dify < 80,000 字符上限。"""
    restored = restore_workflow_object(state, 'state')
    if restored is not state:
        state.clear()
        state.update(restored)
    active_statuses = {'inquiring', 'negotiating', 'matched'}
    cur_k = str(current_mid) if current_mid else ''
    inqs = state.get('inquiries') or []
    act_inqs = [i for i in inqs if i.get('status') in active_statuses]
    terminal_qids = {
        qid for i in inqs if i.get('status') not in active_statuses for qid in i.get('related_quote_ids') or []
    }
    term_inqs = [i for i in inqs if i.get('status') not in active_statuses][-10:]
    # 待确认/待改口的成交单、焦点询价与本轮触达/链接询价永不淘汰；较早的当日已确认成交仅保留自身身份，不传递钉死已结案询价/原行情/长原文。
    protected_deal_ids = _compaction_protected_deal_ids(state)
    cur_link_eids = (
        {str(e) for e in ((state.get('message_quote_links') or {}).get(cur_k) or []) if e}
        if cur_k else set()
    )
    hot_deal_ids = _compaction_hot_deal_ids(state, cur_k, cur_link_eids)
    deal_inq_ids = {
        str(d.get('inquiry_id')) for d in (state.get('deals') or [])
        if str(d.get('deal_id') or '') in hot_deal_ids and d.get('inquiry_id')
    }
    protected_inq_ids: set[str] = set(deal_inq_ids)
    if state.get('focus_inquiry_id'):
        protected_inq_ids.add(str(state['focus_inquiry_id']))
    for i in inqs:
        iid = str(i.get('inquiry_id') or '')
        if not iid:
            continue
        if (
            iid in cur_link_eids
            or (cur_k and (
                str(i.get('created_message_id') or '') == cur_k
                or str(i.get('updated_message_id') or '') == cur_k
                or cur_k in (str(m) for m in (i.get('source_message_ids') or []))
            ))
        ):
            protected_inq_ids.add(iid)
    # 只保留可冲回、可补核量的父询价，不据此钉住历史长原文或所有旧盘口。
    booked_inq_ids = {
        d['inquiry_id'] for d in (state.get('deals') or ()) if d.get('inquiry_id')
        and d.get('deal_id') in protected_deal_ids and d.get('status') in ('matched', 'confirmed')
    }
    kept_inq_ids = {i['inquiry_id'] for i in [*act_inqs, *term_inqs]} | protected_inq_ids
    state['inquiries'] = [i for i in inqs if i['inquiry_id'] in kept_inq_ids]
    for i in state['inquiries']:
        if i.get('status') in active_statuses:
            continue
        if len(i.get('source_message_ids') or []) > 15:
            i['source_message_ids'] = i['source_message_ids'][-15:]
        if len(i.get('related_quote_ids') or []) > 12:
            i['related_quote_ids'] = i['related_quote_ids'][-12:]

    protected_qids: set[str] = set()
    protected_qids_hard: set[str] = set()
    protected_bkeys: set[str] = set()
    for i in state['inquiries']:
        is_act = i.get('status') in active_statuses
        is_prot = str(i.get('inquiry_id') or '') in protected_inq_ids
        if is_act or is_prot:
            rel_q = [str(q) for q in (i.get('related_quote_ids') or []) if q]
            protected_qids.update(rel_q)
            if is_prot:
                protected_qids_hard.update(rel_q)
            bk = _bond_key(i['fields'].get('bond_code'), i['fields'].get('bond_name'))
            if bk != 'UNKNOWN':
                protected_bkeys.add(bk)
    if state.get('focus_quote_id'):
        protected_qids.add(state['focus_quote_id'])
        protected_qids_hard.add(str(state['focus_quote_id']))
    for e in cur_link_eids:
        if e.startswith('sq-'):
            protected_qids.add(e)
            protected_qids_hard.add(e)
    for q in (state.get('quotes') or []):
        qid = str(q.get('quote_id') or '')
        if qid and cur_k and (
            str(q.get('source_message_id') or '') == cur_k
            or str(q.get('updated_message_id') or '') == cur_k
        ):
            protected_qids.add(qid)
            protected_qids_hard.add(qid)
    protected_qids.update((state.get('recent_batch_quote_ids') or [])[-35:])

    fuzzies = state.get('fuzzy_inquiries') or []
    active_fid = state.get('active_fuzzy_inquiry_id')
    kept_fuzzies = []
    for fz in fuzzies:
        if fz.get('fuzzy_inquiry_id') == active_fid or fz in fuzzies[-8:]:
            if len(fz.get('candidate_quote_ids') or []) > 35:
                fz['candidate_quote_ids'] = fz['candidate_quote_ids'][-35:]
            if len(fz.get('source_message_ids') or []) > 12:
                fz['source_message_ids'] = fz['source_message_ids'][-12:]
            kept_fuzzies.append(fz)
            if fz.get('status') in ('open', 'quoted'):
                protected_qids.update(fz.get('candidate_quote_ids') or [])
    state['fuzzy_inquiries'] = kept_fuzzies

    quotes = state.get('quotes') or []
    for q in quotes:
        if len(str(q.get('evidence_text') or '')) > 200:
            q['evidence_text'] = str(q['evidence_text'])[:200]
        if len(q.get('source_message_ids') or []) > 12:
            q['source_message_ids'] = q['source_message_ids'][-12:]
    # 活跃档位均可按原编号引用，只有非活跃且无关联的行情才参与历史窗口淘汰。
    inactive_quotes = [q for q in quotes if q.get('status') != 'active']
    kept_qids = (
        {q['quote_id'] for q in quotes if q.get('status') == 'active'}
        | {q['quote_id'] for q in inactive_quotes[-6:]} | protected_qids
    )
    state['quotes'] = [q for q in quotes if q['quote_id'] in kept_qids]

    for q in state['quotes']:
        if q.get('status') == 'active' or str(q.get('quote_id') or '') in protected_qids_hard:
            bk = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
            if bk != 'UNKNOWN':
                protected_bkeys.add(bk)

    anchors = state.get('bond_anchors') or {}
    if len(anchors) > 45:
        sorted_anc_items = sorted(
            anchors.items(),
            key=lambda kv: (kv[0] in protected_bkeys, kv[1].get('turn_seq', 0)),
        )
        keep_count = max(45, len(protected_bkeys))
        state['bond_anchors'] = dict(sorted_anc_items[-keep_count:])

    deals = state.get('deals') or []
    for d in deals:
        if len(str(d.get('evidence_text') or '')) > 200:
            d['evidence_text'] = str(d['evidence_text'])[:200]
    if len(deals) > 15:
        state['deals'] = _evict_deals(deals, protected_deal_ids, len(deals) - 15)

    if len(state.get('issues') or []) > 20:
        state['issues'] = state['issues'][-20:]

    seen_ids = state.get('seen_message_ids') or []

    protected_source_mids: set[str] = {cur_k} if cur_k else set()
    for i in state['inquiries']:
        if i.get('status') in active_statuses or str(i.get('inquiry_id') or '') in protected_inq_ids:
            for mk in ('created_message_id', 'updated_message_id'):
                if i.get(mk):
                    protected_source_mids.add(str(i[mk]))
            for sm in (i.get('source_message_ids') or []):
                if sm:
                    protected_source_mids.add(str(sm))
    for q in state['quotes']:
        if q.get('status') == 'active' or str(q.get('quote_id') or '') in protected_qids_hard:
            for mk in ('source_message_id', 'updated_message_id'):
                if q.get(mk):
                    protected_source_mids.add(str(q[mk]))

    def _reconcile_spot_refs() -> None:
        """写回前同步清理 message_quote_links / focus / 批量缓存 / bond_anchors 中的已淘汰悬空引用。"""
        live_inq_ids = {str(i['inquiry_id']) for i in (state.get('inquiries') or []) if i.get('inquiry_id')}
        live_qids = {str(q['quote_id']) for q in (state.get('quotes') or []) if q.get('quote_id')}
        live_deal_ids = {str(d['deal_id']) for d in (state.get('deals') or []) if d.get('deal_id')}
        live_fids = {str(f['fuzzy_inquiry_id']) for f in (state.get('fuzzy_inquiries') or []) if f.get('fuzzy_inquiry_id')}
        valid_eids = live_inq_ids | live_qids | live_deal_ids | live_fids

        raw_links = state.get('message_quote_links') or {}
        cleaned_l: dict[str, list[str]] = {}
        for m_k, e_list in raw_links.items():
            kept_e = [eid for eid in (e_list or []) if str(eid) in valid_eids]
            if kept_e:
                cleaned_l[m_k] = kept_e
        state['message_quote_links'] = cleaned_l

        if isinstance(state.get('focus_inquiry_stack'), list):
            state['focus_inquiry_stack'] = [eid for eid in state['focus_inquiry_stack'] if str(eid) in live_inq_ids]
        if state.get('focus_inquiry_id') and str(state['focus_inquiry_id']) not in live_inq_ids:
            stack = state.get('focus_inquiry_stack') or []
            fallback_fid = stack[-1] if stack else next(
                (i['inquiry_id'] for i in reversed(state.get('inquiries') or []) if i.get('status') in active_statuses),
                None,
            )
            state['focus_inquiry_id'] = fallback_fid
        if state.get('focus_quote_id') and str(state['focus_quote_id']) not in live_qids:
            state['focus_quote_id'] = None
        if state.get('active_fuzzy_inquiry_id') and str(state['active_fuzzy_inquiry_id']) not in live_fids:
            state['active_fuzzy_inquiry_id'] = None
        if isinstance(state.get('recent_batch_inquiry_ids'), list):
            state['recent_batch_inquiry_ids'] = [eid for eid in state['recent_batch_inquiry_ids'] if str(eid) in live_inq_ids]
        for qk in ('recent_batch_quote_ids', 'recent_directed_quote_ids'):
            if isinstance(state.get(qk), list):
                state[qk] = [qid for qid in state[qk] if str(qid) in live_qids]
        for anchor in (state.get('bond_anchors') or {}).values():
            if not isinstance(anchor, dict):
                continue
            if anchor.get('last_inquiry_id') and str(anchor['last_inquiry_id']) not in live_inq_ids:
                anchor['last_inquiry_id'] = None
            if anchor.get('last_quote_id') and str(anchor['last_quote_id']) not in live_qids:
                anchor['last_quote_id'] = None
                anchor['book_source'] = None
            if anchor.get('last_deal_id') and str(anchor['last_deal_id']) not in live_deal_ids:
                anchor['last_deal_id'] = None

    _reconcile_spot_refs()

    sources = state.get('sources') or {}
    if len(seen_ids) > 120:
        referenced = protected_source_mids | set(state['message_quote_links'])
        state['seen_message_ids'] = [mid for mid in seen_ids[:-120] if mid in referenced] + seen_ids[-120:]
    keep_source_mids = set(state['seen_message_ids'][-35:]) | set(state['message_quote_links'].keys()) | protected_source_mids
    pruned_sources = {}
    for s_mid, src in list(sources.items()):
        if s_mid not in keep_source_mids:
            continue
        src_copy = dict(src)
        cap = 500 if s_mid == current_mid else 240
        if len(str(src_copy.get('raw_text') or '')) > cap:
            src_copy['raw_text'] = str(src_copy['raw_text'])[:cap]
        pruned_sources[s_mid] = src_copy
    if len(pruned_sources) > 45:
        keys_s = list(pruned_sources.keys())
        non_prot_s = [k for k in keys_s if k not in protected_source_mids]
        drop_n = min(len(non_prot_s), len(keys_s) - 45)
        drop_s = set(non_prot_s[:drop_n])
        pruned_sources = {k: v for k, v in pruned_sources.items() if k not in drop_s}
    state['sources'] = pruned_sources

    def _finish_window() -> None:
        # 保留可反向核量的数据，不将已全额成交的旧询价、原行情和长原文留在当前列表。
        cold = booked_inq_ids - {i['inquiry_id'] for i in state['inquiries']}
        booked = {k: v for k, v in (state.get('booked_inquiries') or {}).items() if k in cold}
        for row in inqs:
            if row['inquiry_id'] not in cold or row.get('status') != 'filled':
                continue
            snapshot = {k: row[k] for k in ('inquiry_id', 'business_quote_id', 'version', 'status', 'deal_locked',
                                             'closed_deal_id', 'closed_deal_ids',
                                             'created_message_id', 'updated_message_id', 'counterparty_sender_id') if k in row}
            snapshot['source_message_ids'] = (row.get('source_message_ids') or [])[-2:]
            snapshot['related_quote_ids'] = []
            snapshot['fields'] = {k: v for k, v in row['fields'].items() if v is not None and k in (
                'bond_code', 'bond_name', 'market', 'our_direction', 'volume_wan', 'counter_volume_wan',
                'filled_volume_wan', 'remaining_volume_wan', 'yield_pct', 'net_price', 'full_price',
                'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'our_price_form', 'counter_price_form',
                'our_account_raw', 'counterparty_account_raw', 'counterparty_institution_raw', 'settlement_raw',
            )}
            booked[row['inquiry_id']] = snapshot
        if booked:
            state['booked_inquiries'] = booked
        else:
            state.pop('booked_inquiries', None)
        # 失去结案记录的旧行情不能再被当成未承接的新档。
        retired = terminal_qids - {
            qid for i in state['inquiries'] for qid in i.get('related_quote_ids') or []
        } - protected_qids_hard
        if retired:
            state['quotes'] = [q for q in state['quotes'] if q['quote_id'] not in retired]
        _reconcile_spot_refs()

    def _pack_window() -> None:
        base_keep = protected_inq_ids | protected_qids_hard | protected_deal_ids
        narrow_keep = {
            str(state[k]) for k in ('focus_inquiry_id', 'focus_quote_id', 'active_fuzzy_inquiry_id', 'pending_deal_amend_id', 'amendment_receipt_id')
            if state.get(k)
        } | {str(i['inquiry_id']) for i in (state.get('inquiries') or []) if i.get('status') in active_statuses and i.get('inquiry_id')} | hot_deal_ids
        try:
            packed = pack_workflow_object(
                state, 'state', max_chars,
                keep_ids=base_keep,
                keep_sources={cur_k} if cur_k else (),
            )
        except ValueError as exc:
            if str(exc) != 'WORKFLOW_STATE_TOO_LARGE':
                raise
            # 外层预览被 bond_anchors.aliases 或大批 keep_ids 撑大时，剥离可重建的锚点别名后再试（归档内保留有效业务状态）。
            _strip_bond_anchor_aliases(state)
            packed = None
            for cand_keep in (base_keep, narrow_keep):
                try:
                    packed = pack_workflow_object(
                        state, 'state', max_chars,
                        keep_ids=cand_keep,
                        keep_sources={cur_k} if cur_k else (),
                    )
                    break
                except ValueError as exc2:
                    if str(exc2) != 'WORKFLOW_STATE_TOO_LARGE':
                        raise
            if packed is None:
                raise ValueError('WORKFLOW_STATE_TOO_LARGE')
        state.clear()
        state.update(json.loads(packed))

    # 同一段消息的入口编号长度不同，不能由报文大小决定业务状态和保留的历史。
    _finish_window()
    if not for_wire:
        return state

    def _dump_len() -> int:
        return len(json.dumps(state, ensure_ascii=False, allow_nan=False, separators=(',', ':')))

    if _dump_len() <= max_chars:
        return state
    try:
        _pack_window()
        return state
    except ValueError as exc:
        if str(exc) != 'WORKFLOW_STATE_TOO_LARGE':
            raise

    # 仅在无损封装也超出传输预算时，才在传输副本上收缩历史（Level >= 2）。
    _strip_bond_anchor_aliases(state)
    for item in [*state['inquiries'], *state['quotes']]:
        item['fields'] = {k: v for k, v in item['fields'].items() if v is not None and v != []}
    if len(state.get('deals') or []) > 10:
        compacted_deals = []
        for d in state['deals']:
            did = str(d.get('deal_id') or '')
            if d.get('status') == 'confirmed' and did not in hot_deal_ids:
                compacted_deals.append(_compact_deal_summary(d))
            else:
                compacted_deals.append(d)
        state['deals'] = compacted_deals
    over_budget = _dump_len() > max_chars
    if over_budget:
        for s_mid, src in list(state['sources'].items()):
            if s_mid != current_mid and len(str(src.get('raw_text') or '')) > 100:
                src['raw_text'] = str(src['raw_text'])[:100]
        over_budget = _dump_len() > max_chars
    # 批量淘汰循环：每次按批次削减陈旧项后再测一次序列化长度，避免逐条删除引发 O(N^2) JSON 序列化开销
    while over_budget:
        progressed = False
        if len(state.get('sources', {})) > 5:
            non_cur = [k for k in state['sources'] if k not in protected_source_mids]
            drop_n = max(1, (len(non_cur) - 4) // 2)
            for k in non_cur[:drop_n]:
                del state['sources'][k]
                progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        # 先清无效行情与不挂在成交上的终态询价，最后才动成交单（受保护成交单/询价/行情永不淘汰）。
        inact_q_indices = [
            idx for idx, q in enumerate(state['quotes'])
            if q.get('status') != 'active' and str(q.get('quote_id') or '') not in protected_qids_hard
        ]
        if inact_q_indices:
            drop_set = set(inact_q_indices[:max(1, len(inact_q_indices) // 2)])
            state['quotes'] = [q for idx, q in enumerate(state['quotes']) if idx not in drop_set]
            progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        live_deal_inq_ids = {
            str(d.get('inquiry_id')) for d in state.get('deals', [])
            if d.get('inquiry_id') and str(d.get('deal_id') or '') in hot_deal_ids and d.get('status') not in ('withdrawn', 'cancelled')
        }
        term_indices = [
            idx for idx, i in enumerate(state['inquiries'])
            if i.get('status') not in active_statuses
            and str(i.get('inquiry_id') or '') not in live_deal_inq_ids
            and i.get('inquiry_id') not in booked_inq_ids
            and str(i.get('inquiry_id') or '') not in protected_inq_ids
        ]
        if term_indices:
            drop_set = set(term_indices[:max(1, len(term_indices) // 2)])
            state['inquiries'] = [i for idx, i in enumerate(state['inquiries']) if idx not in drop_set]
            progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        if len(state.get('deals', [])) > 2:
            before_n = len(state['deals'])
            drop_n = max(1, (before_n - 2) // 2)
            state['deals'] = _evict_deals(state['deals'], protected_deal_ids, drop_n)
            if len(state['deals']) < before_n:
                progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        kept_deal_inq_ids = {
            str(d.get('inquiry_id')) for d in state.get('deals', [])
            if str(d.get('deal_id') or '') in hot_deal_ids and d.get('inquiry_id')
        }
        term_indices = [
            idx for idx, i in enumerate(state['inquiries'])
            if i.get('status') not in active_statuses
            and str(i.get('inquiry_id') or '') not in kept_deal_inq_ids
            and i.get('inquiry_id') not in booked_inq_ids
            and str(i.get('inquiry_id') or '') not in protected_inq_ids
        ]
        if term_indices:
            drop_set = set(term_indices[:max(1, len(term_indices) // 2)])
            state['inquiries'] = [i for idx, i in enumerate(state['inquiries']) if idx not in drop_set]
            progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        act_bkeys = {_bond_key(i['fields'].get('bond_code'), i['fields'].get('bond_name')) for i in act_inqs} | protected_bkeys
        anc_keys = [k for k in state.get('bond_anchors', {}) if k not in act_bkeys]
        if anc_keys and len(state['bond_anchors']) > max(10, len(act_inqs)):
            drop_n = max(1, len(anc_keys) // 2)
            for k in anc_keys[:drop_n]:
                del state['bond_anchors'][k]
                progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        # 若超预算且仍有未压缩的当日已确认成交，将其进一步压为紧凑身份摘要。
        if any(d.get('status') == 'confirmed' and 'evidence_text' in d for d in state.get('deals', [])):
            state['deals'] = [
                _compact_deal_summary(d) if d.get('status') == 'confirmed' and 'evidence_text' in d else d
                for d in state['deals']
            ]
            progressed = True
        if progressed and _dump_len() <= max_chars:
            break
        # 已无可淘汰的历史时，交给传输层无损封装，不能删除未结案的询价。
        if not progressed:
            break
        over_budget = _dump_len() > max_chars

    _finish_window()
    if _dump_len() > max_chars:
        _pack_window()
    return state


def _ignore_spot_turn(state, message, reason, *, withdrawn_count=0):
    """保留回执、顺序及应答分界，禁止用资讯或撤回包装反向修改业务。"""
    mid = str(message['message_id'])
    state['turn_seq'] += 1
    state['version'] += 1
    state['seen_message_ids'].append(mid)
    state.pop('pending_deal_product_question', None)
    state['sources'][mid] = {k: message.get(k) for k in (
        'message_id', 'message_direction', 'message_time', 'sender_id', 'withdrawn_message_id')}
    keep = reason == 'NON_EXECUTABLE_DOCUMENT'
    state['sources'][mid].update(raw_text=message['raw_text'] if keep else '', ignored_reason=reason)
    if keep:
        state['sources'][mid]['input_fingerprint'] = conversation_fingerprint(message)
    _compact_spot_state(state, current_mid=mid, for_wire=False)
    result = _format_spot_output(
        state, message, processing_status='ok', intents=['IGNORE_NON_SPOT'],
        quote_results=[], amendment_results=[], deal_results=[], message_items=[], shorthands=[],
        issues=[], attr_level='NONE', attr_reason='已忽略', target_inquiry_ids=[], target_quote_ids=[],
        gate_reasons=[reason], gated_only=True)
    result['message_analysis'].update(ignored_reason=reason, observation_only=True,
                                      primary_intent_cn='已忽略', intents_cn=['已忽略'])
    if reason == 'WITHDRAWN_COPY' and withdrawn_count:
        result['message_analysis'].update(primary_intent_cn='成交', intents_cn=['成交'],
            withdrawn_receipt_count=withdrawn_count, source_intent='DEAL_REPORT', counts_as_deal=False)
    result.update(business_rows=[], entity_lookup_requests=[])
    return result


def is_market_quote_intent(intents, target_inquiry_ids, deal_results) -> bool:
    """只认本轮的行情意图，不把同时指向询价或成交的对话改成纯行情。"""
    if target_inquiry_ids or deal_results:
        return False
    actions = set(intents or ()) - {'ACK', 'CHAT'}
    return bool(actions) and actions <= {'NEW_QUOTE', 'COUNTER_QUOTE'}


def _current_text_exercise_flag(raw_text: str | None) -> str:
    """严格检查当前消息文本自身的报价/格式化成交要素是否含『行权』字样（done/tkn/gvn/给你/点了/好 等无行权字样时返回空）。"""
    if not raw_text:
        return ''
    s = strip_placeholder_noise(norm_spot_text(raw_text))
    if '行权' not in s:
        return ''
    s = re.sub(r'(?:到期日|行权日)\s*[:：]?\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}', ' ', s)
    s = re.sub(r'行权\s*/\s*到期|\(\s*行\s*/\s*到\s*\)', ' ', s)
    s = re.sub(r'--\s*\(\s*\*?\s*[,，]?\s*(?:行权|到期)\s*\)', ' ', s)
    if re.search(r'\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)?\s*\*?%?\s*(?:\(\s*\*?\s*[,，]?\s*)?行权|行权\s*\)?\s*\d+(?:\.\d+)?', s, re.I):
        return '行权'
    return ''


def _current_text_settlement_raw(raw_text: str | None) -> str | None:
    """仅从当前消息原文自身提取清算日期/T+x 表达式（done/tkn/gvn/好 等原文无日期信息时返回 None，绝不继承前文日期）。"""
    if not raw_text:
        return None
    s = strip_placeholder_noise(norm_spot_text(raw_text))
    if not s.strip():
        return None
    s = re.sub(r'(?:到期日|行权日)\s*[:：]?\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}', ' ', s)
    s = re.sub(r'(?<![0-9])\d{1,2}:\d{2}(?::\d{2})?(?![0-9])', ' ', s)
    s = TENOR_TOKEN_RE.sub(' ', s)
    s = BOND_CODE_FULL_RE.sub(' ', s)
    m = SETTLEMENT_DATE_TOKEN_RE.search(s) or SETTLEMENT_TOKEN_RE.search(s)
    if not m:
        return None
    return re.sub(r'\s+', '', m.group(0)).upper()


def _bound_bond_name(raw, code, market):
    """只有相邻的完整代码和简称才能形成名称补充，排除其他行的数字。"""
    candidates = set()
    for line in raw.splitlines():
        matches = list(re.finditer(r'(?<![0-9A-Za-z.])(\d{6,9})(?:\.(IB|SH|SZ|BJ))?(?![0-9A-Za-z.])', line, re.I))
        if len(matches) != 1 or matches[0][1] != code:
            continue
        hit = matches[0]
        if market and hit[2] and market != hit[2].upper():
            continue
        for name in _bond_name_matches(line, NEW_BOND_NAME_RE):
            value = re.sub(r'\(\d{6,9}\)$', '', name[0])
            if any(w in value for w in NEW_BOND_NAME_STOPWORDS):
                continue
            start = name.start()
            end = start + len(value)
            if end <= hit.start() or hit.end() <= start:
                gap = line[end:hit.start()] if end <= hit.start() else line[hit.end():start]
                if re.fullmatch(r'[\s(),:、\-]*', gap):
                    candidates.add(value)
    return next(iter(candidates)) if len(candidates) == 1 else None


def _bind_inquiry_evidence(state, message, target_ids, items, quotes):
    """只补本轮已经确定归属的空字段，不从模型给出的任意子串选择产品或标的。"""
    raw = norm_spot_text(message.get('raw_text') or '')
    if not target_ids or message.get('source_text_complete') is False:
        return
    single = len(set(target_ids)) == 1
    for inq in state.get('inquiries') or ():
        if inq.get('inquiry_id') not in target_ids or _is_focus_closed(state, inq):
            continue
        f = inq['fields']
        patch = {}
        name, code, market = f.get('bond_name'), f.get('bond_code'), f.get('market')
        linked = set(inq.get('related_quote_ids') or ())
        legs = [q for q in quotes if q.get('quote_id') in linked and _inquiry_matches_bond(q, code, name, market)]
        pairs = _named_bond_codes(raw, name) if name else set()
        if name and not code:
            # 先前的简称锚点会遮住券名，此时从原文找同名括号码，不改上游的选券结果。
            if not pairs and name in raw and not ACK_CTX_NEGATION_RE.search(raw):
                pairs = {(a['bond_code'], a.get('market')) for a in (state.get('bond_anchors') or {}).values()
                         if a.get('bond_code') and a.get('bond_name') == name}
                if not any((q.get('fields') or {}).get('bond_code') for q in legs):
                    pairs.clear()
            if len(pairs) == 1:
                digits, suffix = next(iter(pairs))
                if not market or not suffix or suffix == market:
                    patch['bond_code'] = digits
                    if suffix and not market:
                        patch['market'] = suffix
        elif code and not name and single:
            candidate = _bound_bond_name(raw, code.split('.')[0], market)
            if candidate:
                patch['bond_name'] = candidate
        if code and not market and len(pairs) <= 1:
            markets = set(re.findall(r'(?<![0-9A-Za-z.])' + re.escape(code.split('.')[0])
                                     + r'\.(IB|SH|SZ|BJ)(?![0-9A-Za-z])', raw, re.I))
            if len(markets) == 1:
                patch['market'] = next(iter(markets)).upper()
        if len(legs) == 1 and legs[0]['fields'].get('volume_lots') and inq.get('created_message_id') == message['message_id']:
            side = {'bid': 'ofr', 'ofr': 'bid'}.get(f.get('our_direction'))
            lots = legs[0]['fields']['volume_lots'].get(side) or []
            selected = inq.get('selected_quote_lot') or {}
            n = 1
            if (selected.get('quote_id') == legs[0]['quote_id'] and selected.get('version') == legs[0]['version']
                    and selected.get('side') == side):
                n = selected.get('ordinal')
            patch['exercise_flag'] = lots[n-1].get('exercise_flag') if type(n) is int and 1 <= n <= len(lots) else None
        elif not f.get('exercise_flag') and len(legs) == 1:
            leg = legs[0]
            if (leg['fields'].get('exercise_flag') == '行权'
                    and _current_text_exercise_flag(leg.get('evidence_text') or '')):
                patch['exercise_flag'] = '行权'
        sent = message.get('message_direction') == 'sent'
        prefix = '' if sent else 'counter_'
        if (single and not f.get('our_direction') and inq.get('updated_message_id') == message.get('message_id')
                and f.get(prefix + 'volume_wan') is not None and f.get(prefix + 'yield_pct') is not None
                and len(_active_inquiries(state)) == 1 and not quotes
                and not re.search(r'[\n?？]|不|没|如果|要素|你|您', raw)
                and re.search(r'\d', raw)):
            action = _our_deal_word_direction(raw)
            if sent and action:
                patch['our_direction'] = action
            elif action and re.search(r'\d\s*(?:万|亿|[kw])?\s*(?:出|买|卖|收|bid|ofr)|(?:出|卖|买|收|bid|ofr)\s*\d', raw, re.I):
                direction, speaker = _detect_direction(raw, 'received')
                if speaker == action and direction:
                    patch['our_direction'] = direction
        if not patch:
            continue
        f.update(patch)
        for item in items:
            if item.get('inquiry_id') == inq['inquiry_id'] and isinstance(item.get('fields'), dict):
                item['fields'].update(patch)


def _finish_inquiry_direction(state, message, targets, items):
    """仅在已确定的新私聊询价上补方向，保留证据级别。默认方向不等于本方曾在该侧报过价。"""
    if message.get('conversation_type') == 'group' or not targets:
        return
    selected = set(targets)
    for inquiry in state.get('inquiries') or []:
        if (inquiry.get('inquiry_id') not in selected or inquiry.get('created_message_id') != message['message_id']
                or inquiry.get('status') in ('expired', 'cancelled', 'filled')):
            continue
        f = inquiry['fields']
        if f.get('our_direction') in ('ofr', 'bid'):
            continue
        side = f.get('counter_market_quote_side')
        direction = {'ofr': 'bid', 'bid': 'ofr'}.get(side)
        reason = 'counter_quote'
        if not direction and len(selected) == 1:
            raw = str(message.get('raw_text') or '').strip()
            if not (CONDITIONAL_RE.search(raw) or ACK_CTX_NEGATION_RE.search(raw) or '\n' in raw):
                action = _our_deal_word_direction(raw)
                if re.fullmatch(r'(?:\d+(?:万|亿|kw)?\s*)?给(?:你|您)?[了吧啦!！。~～]*', raw, re.I):
                    action = 'ofr'
                if action:
                    direction = action if message.get('message_direction') == 'sent' else {'bid': 'ofr', 'ofr': 'bid'}[action]
                    reason = 'action'
        f['our_direction'] = direction or 'bid'
        f['our_direction_source'] = reason if direction else 'default_bid'
        _enrich_inquiry_bid_ofr_highlight(inquiry)
        for item in items:
            if item.get('inquiry_id') == inquiry['inquiry_id'] and not item.get('deal_id') and item.get('fields'):
                item['fields'].update(f)


def _complete_cash_quantity(terms, raw):
    """已明确价型和完整数量时，仅纯现金价首报或单独改量可以跳过补槽。"""
    form = terms.get('our_price_form')
    field = {'净价': 'net_price', '全价': 'full_price'}.get(form)
    if (not field or terms.get(field) is None or not terms.get('bond_code') or not terms.get('volume_wan')
            or terms.get('our_direction') not in ('bid', 'ofr') or terms.get('our_direction_source') == 'default_bid'
            or terms.get('invalid_volume') or '\n' in raw
            or any(terms.get(k) is not None for k in _OFFER_PRICE_KEYS if k != field)):
        return False
    text = strip_broker_decor(norm_spot_text(raw)).strip(' ，,。!~')
    change = re.fullmatch(rf'(?:{_SIZE_FIELD}\s*(?:改|调整|变更|更正)|改{_SIZE_FIELD})\s*(?:为|成|到|至)?\s*(.+)', text)
    if change:
        quantity = change[1]
    else:
        price = extract_price_form_token(text)
        if (not price or form not in price['raw_token'] or price.get('is_shorthand')
                or not _num_close(price['value'], terms[field])):
            return False
        start, end = price['span']
        text = text[:start] + ' ' + text[end:]
        text = BOND_CODE_FULL_RE.sub(' ', text, count=1)
        if terms.get('bond_name'):
            text = text.replace(terms['bond_name'], ' ', 1)
        text, count = _EXPLICIT_QUOTE_DIR_RE.subn(' ', text)
        if count != 1:
            return False
        quantity = text.strip(' \t(),，')
    amount, _ = parse_amount_expression(quantity, domain='spot')
    return _num_close(amount, terms['volume_wan'])


def _format_spot_output(
    state: dict,
    message: dict,
    *,
    processing_status: str,
    intents: list[str],
    quote_results: list[dict],
    fuzzy_results: list[dict] | None = None,
    amendment_results: list[dict],
    deal_results: list[dict],
    message_items: list[dict],
    shorthands: list[dict],
    issues: list[dict],
    attr_level: str,
    attr_reason: str,
    target_inquiry_ids: list[str],
    target_quote_ids: list[str],
    target_fuzzy_inquiry_ids: list[str] | None = None,
    gate_reasons: list[str] | None = None,
    gated_only: bool = False,
    notices: list[dict] | None = None,
    reference_info: dict | None = None,
    withdrawn_results: list[dict] | None = None,
    deal_supplements: list[dict] | None = None,
    bond_mentions: list[dict] | None = None,
    formal_ticket_in_message: bool = False,
) -> dict:
    now_h = _message_epoch_hours(message.get('message_time'))
    if not deal_results and not gated_only and not issues:
        _bind_inquiry_evidence(state, message, target_inquiry_ids, message_items, quote_results)
    if not gated_only:
        _finish_inquiry_direction(state, message, target_inquiry_ids, message_items)
    current_results = [
        _enrich_inquiry_bid_ofr_highlight(copy.deepcopy(inq))
        for inq in state.get('inquiries', [])
        if inq.get('status') not in ('cancelled', 'expired')
        and (
            now_h is None
            or not isinstance(inq.get('updated_epoch_hours'), (int, float))
            or (now_h - inq['updated_epoch_hours']) <= 18.0
        )
    ]
    final_results = [
        _enrich_inquiry_bid_ofr_highlight(copy.deepcopy(inq))
        for inq in state.get('inquiries', [])
        if inq.get('status') in ('matched', 'partial_filled', 'filled')
        and (
            now_h is None
            or not isinstance(inq.get('updated_epoch_hours'), (int, float))
            or (now_h - inq['updated_epoch_hours']) <= 18.0
        )
    ]
    # 返回行字段齐全，历史行情不重复存两列空的元价，以免挤占会话上下文。
    for quote in quote_results:
        fields = quote.get('fields')
        if fields is not None:
            fields.setdefault('bid_price_yuan', None)
            fields.setdefault('ofr_price_yuan', None)
    business_records = build_business_records(state, current_mid=message.get('message_id'))
    mid_str = str(message['message_id'])
    changes = []
    if intents not in (['DUPLICATE_IGNORED'], ['BOND_NAME_COMPLETED']):
        for q in quote_results:
            changes.append({
                'event_type': 'cancel_quote' if q.get('status') == 'cancelled' else 'quote',
                'quote_id': q.get('quote_id'),
                'version': q.get('version', 1),
                'status': q.get('status'),
            })
        for fz in (fuzzy_results or []):
            changes.append({
                'event_type': 'fuzzy_inquiry',
                'fuzzy_inquiry_id': fz.get('fuzzy_inquiry_id'),
                'version': fz.get('version', 1),
                'status': fz.get('status'),
            })
        amended_inq_ids = {am.get('inquiry_id') for am in amendment_results if am.get('inquiry_id')}
        for inq in state.get('inquiries', []):
            iid = inq.get('inquiry_id')
            if inq.get('created_message_id') == mid_str and iid not in amended_inq_ids:
                changes.append({
                    'event_type': 'open_inquiry',
                    'inquiry_id': iid,
                    'version': inq.get('version', 1),
                    'status': inq.get('status'),
                })
            elif inq.get('updated_message_id') == mid_str and inq.get('status') == 'cancelled' and iid not in amended_inq_ids:
                changes.append({
                    'event_type': 'cancel_inquiry',
                    'inquiry_id': iid,
                    'version': inq.get('version', 1),
                    'status': 'cancelled',
                })
        for am in amendment_results:
            changes.append({
                'event_type': 'amend',
                'amendment_id': am.get('amendment_id'),
                'target_type': am.get('target_type'),
                **({'deal_id': am['deal_id']} if am.get('deal_id') else {}),
                'inquiry_id': am.get('inquiry_id'),
                'quote_id': am.get('quote_id'),
                'version': am.get('version'),
                'operations': copy.deepcopy(am.get('operations', [])),
            })
        for dl in deal_results:
            changes.append({
                'event_type': 'withdraw_deal' if dl.get('status') == 'withdrawn' else 'deal',
                'deal_id': dl.get('deal_id'),
                'inquiry_id': dl.get('inquiry_id'),
                'status': dl.get('status'),
            })
        dl_ids = {str(dl.get('deal_id')) for dl in deal_results if dl.get('deal_id')}
        for wdl in (withdrawn_results or []):
            if str(wdl.get('deal_id')) in dl_ids:
                continue
            changes.append({
                'event_type': 'withdraw_ticket',
                'withdrawn_id': wdl.get('withdrawn_id') or wdl.get('deal_id'),
                'inquiry_id': wdl.get('inquiry_id'),
                'status': 'withdrawn',
            })
        for sdl in (deal_supplements or []):
            changes.append({
                'event_type': 'deal_supplement',
                'deal_id': sdl.get('deal_id'),
                'inquiry_id': sdl.get('inquiry_id'),
                'status': sdl.get('status'),
            })
    if intents:
        primary_intent = intents[0]
    elif processing_status == 'needs_clarification':
        primary_intent = 'NEEDS_CLARIFICATION'
    else:
        primary_intent = 'CHAT'
    quote_scope = None
    if 'BOND_NAME_COMPLETED' in intents:
        quote_scope = 'identity'
    elif quote_results and {'NEW_QUOTE', 'COUNTER_QUOTE'}.intersection(intents):
        if len(quote_results) > 1:
            quote_scope = 'batch'
        elif quote_results[0].get('directed'):
            quote_scope = 'directed'
        elif is_market_quote_intent(intents, target_inquiry_ids, deal_results):
            quote_scope = 'single'
    quote_label = {'single': '单券报价', 'batch': '批量报价', 'directed': '定向报价'}.get(quote_scope)
    intents_cn = [
        quote_label if (quote_label and it in ('NEW_QUOTE', 'COUNTER_QUOTE'))
        else SPOT_INTENT_LABELS_CN.get(it, it) for it in intents
    ]
    if intents_cn:
        primary_intent_cn = intents_cn[0]
    elif processing_status == 'needs_clarification':
        primary_intent_cn = '待澄清'
    else:
        primary_intent_cn = '日常沟通'
    raw_for_fast = str(message.get('raw_text') or '').strip()
    all_withdrawn: list[dict] = list(withdrawn_results or [])
    _seen_w = {str(w.get('deal_id')) for w in all_withdrawn}
    for dl in deal_results:
        if dl.get('status') == 'withdrawn' and str(dl.get('deal_id')) not in _seen_w:
            all_withdrawn.append(copy.deepcopy(dl))
            _seen_w.add(str(dl.get('deal_id')))
    is_trivial_chat = (
        bool(intents)
        and set(intents) <= {'CHAT', 'ACK'}
        and not re.search(r'\d|bid|ofr|出|收|拿|给|卖|买|二永|存单|永续|二级|国开|农发|口行|放|户', raw_for_fast, re.I)
    )
    # 归约层禁止模型建立或修改成交。已确认的纯应答也没有可以额外写入的要素。
    # 在决定是否请求模型时复用同一条件，避免调用后才丢弃结果。
    confirmed_only = (
        'MATCH_CONFIRM' in intents
        and not issues and not re.search(r'\d|行权|到期|发|放|户|清算|交割', raw_for_fast)
    ) or (
        formal_ticket_in_message and set(intents) == {'ACK'} and not issues
        and not (target_inquiry_ids or quote_results or amendment_results)
        and bool((state.get('sources', {}).get(mid_str) or {}).get('receipt_ids'))
    )
    # 模型只能补缺失字段。对手发言不能改本方量、户名和清算，且只有明确复述本方价才可补它。
    # 唯一目标的券码和对手价量均已齐备、也无行权或复述信息时，不再请求一个必被丢弃的补充。
    complete_counter = complete_sender = False
    if (message.get('message_direction') == 'received' and len(target_inquiry_ids) == 1
            and not issues and not re.search(r'你|您|行权|到期', raw_for_fast)):
        selected = _inquiry_by_id(state, target_inquiry_ids[0])
        terms = (selected or {}).get('fields') or {}
        complete_counter = bool(terms.get('bond_code') and terms.get('counter_yield_pct') is not None
                                and terms.get('counter_volume_wan') is not None)
    if message.get('message_direction') == 'sent' and len(target_inquiry_ids) == 1 and not issues:
        selected = _inquiry_by_id(state, target_inquiry_ids[0])
        terms = (selected or {}).get('fields') or {}
        # 发言方可补的方向、收益率和量已齐，不能再用可选的模型输出改写这些证据。
        # 已定位单券且唯一数字已还原为本方收益率时，没有第二个独立数量依据。
        price_only = (terms.get('price_notation') == 'YIELD_SHORTHAND'
                      and terms.get('bond_code') and terms.get('bond_name')
                      and terms.get('our_direction_source') != 'default_bid'
                      and selected.get('updated_message_id') == mid_str
                      and not re.search(r'[\n万亿千百手张元份]|(?i:kw|[kwe])(?![a-z])', raw_for_fast)
                      and re.findall(r'\d+(?:\.\d+)?', raw_for_fast) == [terms.get('raw_price_token')])
        complete_sender = (terms.get('our_direction') in ('bid', 'ofr') and terms.get('yield_pct') is not None
                           and (terms.get('volume_wan') is not None or price_only))
        # 本方只报量并点明要询的另一侧价格。唯一价格已有归属，不开放本方收益率给模型。
        if (not complete_sender and terms.get('volume_wan') and terms.get('counter_yield_pct') is not None
                and selected.get('updated_message_id')==mid_str and '\n' not in raw_for_fast
                and set(intents) <= {'MODIFY','NEW_INQUIRY'}):
            pattern = _ASK_OFR_PRICE if terms.get('our_direction')=='bid' else _ASK_BID_PRICE
            asked = pattern.search(raw_for_fast)
            if asked and _num_close(asked[1],terms['counter_yield_pct']):
                volume_terms, rejected = amount_expression_spans(raw_for_fast,domain='spot')
                complete_sender = (not rejected and len(volume_terms)==1
                                   and _num_close(volume_terms[0][2],terms['volume_wan']))
        if not complete_sender and not quote_results and set(intents) <= {'MODIFY', 'NEW_INQUIRY'}:
            complete_sender = _complete_cash_quantity(terms, raw_for_fast)
    patch_allowed = not (gated_only or bond_mentions or 'BOND_NAME_COMPLETED' in intents or 'CANCEL' in intents or 'DEAL_REPORT' in intents or deal_results or confirmed_only or complete_counter or complete_sender
                         or {'MARKET_TRADE_REFERENCE', 'UNASSIGNED_ACCOUNT', 'DEAL_AMEND_CONFLICT',
                             'COLLECTIVE_INSTRUCTION', 'QUANTITY_REPLACEMENT', 'SIZED_ACCEPTANCE'}.intersection(gate_reasons or ()))
    # 没有可写目标的普通文本不发起空仲裁。图像识别使用独立的工作流分支。
    no_open_target = not any(
        i.get('status') not in ('filled', 'cancelled', 'expired', 'withdrawn') and not i.get('deal_locked')
        for i in state.get('inquiries', ())
    )
    needs_llm = patch_allowed and not (
        intents in (['NEW_QUOTE'], ['DUPLICATE_IGNORED'], ['IGNORE_NON_SPOT'])
        or is_trivial_chat or (no_open_target and not issues and not quote_results)
    )
    analysis = {
        'primary_intent': primary_intent,
        'primary_intent_cn': primary_intent_cn,
        'intents': intents,
        'intents_cn': intents_cn,
        'target_inquiry_ids': target_inquiry_ids,
        'target_quote_ids': target_quote_ids,
        'target_fuzzy_inquiry_ids': target_fuzzy_inquiry_ids or [],
        'attribution_level': attr_level,
        'attribution_reason': attr_reason,
        'shorthand_recognitions': shorthands,
        'quote_count_in_message': 0 if quote_scope == 'identity' else len(quote_results),
        'amendment_count_in_message': len(amendment_results),
        'deal_count_in_message': len([d for d in deal_results if d.get('status') != 'withdrawn']),
        'withdrawn_count_in_message': len(all_withdrawn),
        'needs_llm_fallback': needs_llm,
        'llm_patch_allowed': patch_allowed,
        'gate_reasons': list(gate_reasons or []),
        'notices': list(notices or []),
    }
    if intents != ['DUPLICATE_IGNORED']:
        question = state.get('pending_deal_product_question')
        if question and question.get('source_message_id') == mid_str:
            analysis['deal_product_question'] = dict(question)
        revisions = [_deal_revision(am) for am in amendment_results if am.get('target_type') == 'deal']
        confirmed = (state.get('sources', {}).get(mid_str) or {}).pop('confirmed_deals', {})
        for did, evidence in confirmed.items():
            revision = (_deal_by_id(state, did) or {}).get('last_revision')
            if revision and revision['source_message_id'] != mid_str:
                revisions.append({**copy.deepcopy(revision), 'status': 'confirmed',
                                  'confirmation_message_id': mid_str, 'confirmation_turn': state.get('turn_seq'),
                                  'confirmation_evidence': evidence})
        if revisions:
            analysis['deal_revisions'] = revisions
        receipt_ids = (state.get('sources', {}).get(mid_str) or {}).pop('receipt_ids', {})
        if receipt_ids:
            changed = {d.get('deal_id') for d in deal_results} | set(confirmed)
            originals = {d['deal_id']: d for d in _live_deals(state) if d.get('deal_id') in receipt_ids}
            receipts = [_receipt_snapshot(originals[did], mid_str, leg)
                        for did, leg in receipt_ids.items() if did in originals and did not in changed]
            if receipts:
                analysis['receipt_confirmations'] = receipts
                analysis['receipt_confirmation_count_in_message'] = len(receipts)
                if not (quote_results or deal_results or amendment_results or target_inquiry_ids or issues):
                    # 到件是当轮的成交意图。它不占用成交序号、业务版本、核销量和对外事件。
                    analysis.update(primary_intent_cn='成交',intents_cn=['成交'],
                                    source_intent='RECEIPT_CONFIRMED',observation_only=True,
                                    counts_as_deal=False,target_deal_ids=[x['deal_id'] for x in receipts])
    terms_reference = (state.get('sources',{}).get(mid_str) or {}).get('deal_terms_reference')
    if terms_reference and not (deal_results or amendment_results or quote_results):
        analysis.update(primary_intent_cn='成交',intents_cn=['成交'],source_intent='DEAL_TERMS',
                        observation_only=True,counts_as_deal=False,target_deal_ids=[terms_reference])
    if quote_scope:
        analysis['quote_scope'] = quote_scope
    if (quote_scope == 'single' and not issues and message.get('message_direction') == 'received'
            and message.get('conversation_type') != 'group' and state['turn_seq'] == 1
            and not reference_info and not message.get('target_quote_id') and '\n' not in raw_for_fast):
        quote = quote_results[0]
        fields = quote['fields']
        if (fields.get('side_source') == 'default' and fields.get('quote_side') == 'ofr'
                and fields.get('ofr_volume_wan') and fields.get('ofr_yield_pct') is not None
                and not is_formatted_market_quote(dict(fields, evidence_text=raw_for_fast), [fields], raw_for_fast)):
            # 仅业务展示提示，不写询价、盘口中的本方条件或 Quebee 方向。
            analysis['our_direction_source'] = 'default_bid'
    if quote_scope == 'identity':
        f = (quote_results or message_items)[0]['fields']
        start = norm_spot_text(raw_for_fast).find(f['bond_name'])
        analysis['bond_name_evidence'] = {
            **bond_name_parts(f['bond_name']), 'bond_code': f.get('bond_code'), 'market': f.get('market'),
            'span': [start, start + len(f['bond_name'])] if start >= 0 else None,
        }
    # 本轮明示要素供业务视图只读展示，避免宿主根据原文二次拆单，或将上轮报价要素套入口头确认。
    if quote_results or deal_results or target_inquiry_ids:
        analysis['formal_ticket_in_message'] = formal_ticket_in_message
        analysis['stated_exercise_flag'] = _current_text_exercise_flag(raw_for_fast)
        analysis['stated_settlement_raw'] = _current_text_settlement_raw(raw_for_fast)
        for quote in quote_results:
            quote['stated_exercise_flag'] = _current_text_exercise_flag(quote.get('evidence_text') or raw_for_fast)
    if bond_mentions:
        analysis['bond_mentions'] = bond_mentions
    if reference_info:
        analysis['reference'] = reference_info
    for notice in notices or ():
        if notice.get('code') == 'UNASSIGNED_ACCOUNT':
            analysis['pending_account'] = notice['our_account_raw']
            analysis['pending_account_scope'] = notice['scope']
        elif notice.get('code') == 'STATED_DEAL_PRICE':
            analysis['reported_deal'] = notice['terms']
            analysis['primary_intent_cn'] = '成交'
        elif notice.get('code') == 'TRADE_PRICE_OFFER':
            analysis['primary_intent_cn'] = '询价'
            if message.get('message_direction') == 'received' and len(quote_results) == 1 and not target_inquiry_ids:
                analysis['sale_quote_id'] = quote_results[0].get('quote_id')
    return {
        'schema_version': 'spot-bond-context-1.0',
        'message_id': str(message['message_id']),
        'conversation_id': str(message['conversation_id']),
        'version': state['version'],
        'processing_status': processing_status,
        'message_intents': intents,
        'message_analysis': analysis,
        'message_items': message_items,
        'quote_results': quote_results,
        'fuzzy_inquiry_results': fuzzy_results or [],
        'current_results': current_results,
        'final_results': final_results,
        'amendment_results': amendment_results,
        'deal_results': deal_results,
        'withdrawn_results': all_withdrawn,
        'deal_supplements': list(deal_supplements or []),
        'business_records': business_records,
        'changes': changes,
        'issues': issues,
        'state': state,
    }
