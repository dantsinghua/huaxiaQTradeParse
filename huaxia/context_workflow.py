"""Pure Code-node adapters for contextual Dify workflow."""
import copy
import hashlib
import json
import re


def _unwrap_model_json_text(raw):
    """Strip Dify 1.x / 0.15 reasoning wrappers (<details...Thinking...</details>, <think>...</think>) and markdown fences."""
    if not isinstance(raw, str):
        return raw
    s = raw.strip()
    thinking_html = (
        '<details style="color:gray;background-color: #f8f8f8;'
        'padding: 8px;border-radius: 4px;" open> '
        '<summary> Thinking... </summary>'
    )
    if s.startswith(thinking_html):
        end_idx = s.find('</details>', len(thinking_html))
        if end_idx < 0:
            raise ValueError('INCOMPLETE_REASONING_WRAPPER')
        s = s[end_idx + len('</details>'):].strip()
    elif s.startswith('<think>'):
        end_idx = s.find('</think>', len('<think>'))
        if end_idx < 0:
            raise ValueError('INCOMPLETE_THINK_WRAPPER')
        s = s[end_idx + len('</think>'):].strip()
    s = re.sub(r'^```(?:json)?\s*|\s*```$', '', s.strip())
    return s.strip()


def _decode_event_output(raw):
    """只折叠模型重复输出的等价事件对象。数组内的重复档位、事件顺序均保留。"""
    if not isinstance(raw, str):
        return raw, False
    text = _unwrap_model_json_text(raw)
    try:
        return json.loads(text), False
    except json.JSONDecodeError as exc:
        if exc.msg != 'Extra data':
            raise

    def unique_object(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError('DUPLICATE_EVENT_KEY')
        return obj

    decoder = json.JSONDecoder(object_pairs_hook=unique_object)
    first, pos = decoder.raw_decode(text)
    if (not isinstance(first, dict) or not isinstance(first.get('events'), list)
            or set(first) - {'events', 'collateral_items'}):
        raise ValueError('EVENT_DOCUMENT_REQUIRED')
    reference = json.dumps(first, sort_keys=True, allow_nan=False)
    while pos < len(text):
        start = re.compile(r'\s*').match(text, pos).end()
        duplicate, pos = decoder.raw_decode(text, start)
        if json.dumps(duplicate, sort_keys=True, allow_nan=False) != reference:
            raise ValueError('CONFLICTING_EVENT_DOCUMENTS')
    return first, True


def _context_security_scan(value):
    handler=globals().get('scan_prompt_input')
    if handler is None:
        from huaxia.prompt_injection import scan_prompt_input as handler
    return handler(value)


_MONEY_END_KEYS = (
    'result_json',
    'state_json',
    'processing_status',
    'collateral_results_json',
    'quote_results_json',
    'business_records_json',
    'amendment_results_json',
    'message_analysis_json',
    'deal_results_json',
    'entity_lookup_requests_json',
)

_MONEY_PLAN_NUM_RE = re.compile(
    r'[\u4e00-\u9fff]{2,}.*(?:(?:\d+|[零〇一二两三四五六七八九十百千万]+)\s*号|第?\s*(?:\d+|[零〇一二两三四五六七八九十]+)\s*期|'
    r'资管计划|信托计划|理财产品|持有期|定开|\d{1,4}[A-Za-z]?$)'
)
_MONEY_CORP_INST_RE = re.compile(
    r'(?:股份有限公司|有限责任公司|有限公司|证券|银行|理财|信托|资产管理|基金管理|期货|保险|产险|寿险|财务)$'
)
_MONEY_COL_HINT_RE = re.compile(
    r'(?:AAA|AA\+?)\s*(?:存单|CD|信用债?)?|(?:利率债|存单|信用债?|国股存单|二永|次永|PPN)',
    re.I,
)


def _compact_money_json(obj):
    return json.dumps(obj, ensure_ascii=False, allow_nan=False, separators=(',', ':'))


def _money_inquiry_evict_rank(inq):
    """淘汰优先级：已撤单(0) → 已确认(1) → 活跃询价(2，最后才动)。"""
    if not isinstance(inq, dict):
        return 0
    status = inq.get('status')
    if status == 'cancelled':
        return 0
    if status == 'confirmed':
        return 1
    return 2


def _money_quote_evict_rank(q, referenced_quote_ids=None):
    """淘汰优先级：已撤/已被替代的行情(0) → 仍有效的未引用行情(1) → 被活跃询价引用的行情(2)。"""
    if not isinstance(q, dict):
        return 0
    if q.get('status') in ('cancelled', 'withdrawn') or q.get('superseded_by_quote_id'):
        return 0
    if referenced_quote_ids and str(q.get('quote_id') or '') in referenced_quote_ids:
        return 2
    return 1


def _money_protected_entity_ids(state, current_mid):
    """计算最高优先级保留集：焦点目标、待答复目标、本轮新建/更新或本轮 message_quote_links 关联的询价/行情及其依赖报价。"""
    cur_k = str(current_mid) if current_mid else ''
    raw_refs = set()
    for fk in ('focus_id', 'focus_inquiry_id', 'focus_quote_id'):
        if state.get(fk):
            raw_refs.add(str(state[fk]))
    pending_q = state.get('pending_question')
    if isinstance(pending_q, dict) and pending_q.get('target_id'):
        raw_refs.add(str(pending_q['target_id']))
    links = state.get('message_quote_links')
    if cur_k and isinstance(links, dict):
        for eid in (links.get(cur_k) or []):
            if eid:
                raw_refs.add(str(eid))
    bqs = state.get('business_quotes') if isinstance(state.get('business_quotes'), dict) else {}
    for ref in list(raw_refs):
        rec = bqs.get(ref)
        if isinstance(rec, dict) and rec.get('entity_id'):
            raw_refs.add(str(rec['entity_id']))

    prot_inqs = set()
    prot_quotes = set()
    prot_bqs = set()
    for inq in (state.get('inquiries') or []):
        if not isinstance(inq, dict):
            continue
        iid = str(inq.get('inquiry_id') or '')
        bqid = str(inq.get('business_quote_id') or '')
        touched = bool(cur_k and (
            str(inq.get('created_message_id') or '') == cur_k
            or str(inq.get('updated_message_id') or '') == cur_k
        ))
        if touched or (iid and iid in raw_refs) or (bqid and bqid in raw_refs):
            if iid:
                prot_inqs.add(iid)
            if bqid:
                prot_bqs.add(bqid)
            if inq.get('source_quote_id'):
                prot_quotes.add(str(inq['source_quote_id']))
            rate_proof = (inq.get('field_sources') or {}).get('rate_pct')
            if isinstance(rate_proof, dict) and rate_proof.get('quote_id'):
                prot_quotes.add(str(rate_proof['quote_id']))

    for q in (state.get('quotes') or []):
        if not isinstance(q, dict):
            continue
        qid = str(q.get('quote_id') or '')
        bqid = str(q.get('business_quote_id') or '')
        touched = bool(cur_k and (
            str(q.get('source_message_id') or '') == cur_k
            or str(q.get('updated_message_id') or '') == cur_k
        ))
        if touched or (qid and qid in raw_refs) or (qid and qid in prot_quotes) or (bqid and bqid in raw_refs):
            if qid:
                prot_quotes.add(qid)
            if bqid:
                prot_bqs.add(bqid)

    return prot_inqs, prot_quotes, prot_bqs


def _evict_by_rank(items, target_len, rank_fn, protected_fn=None):
    """按优先级从低到高、同级内从旧到新淘汰，直到不超过 target_len；受保护项永不淘汰，剩余元素保持原顺序。"""
    if not isinstance(items, list) or len(items) <= target_len:
        return items
    evictable = [idx for idx, item in enumerate(items) if not (protected_fn and protected_fn(item))]
    if not evictable:
        return items
    order = sorted(evictable, key=lambda idx: (rank_fn(items[idx]), idx))
    drop_n = min(len(order), len(items) - max(0, target_len))
    drop = set(order[:drop_n])
    return [item for idx, item in enumerate(items) if idx not in drop]


def _money_protected_source_ids(state, current_mid, prot_inqs=None, prot_quotes=None):
    """返回 (hard_keep, soft_keep)：hard_keep 为本轮与保留集实体的来源（永不优先淘汰），soft_keep 为其余活跃询价/行情来源。"""
    if prot_inqs is None or prot_quotes is None:
        prot_inqs, prot_quotes, _ = _money_protected_entity_ids(state, current_mid)
    hard_keep = {str(current_mid)} if current_mid else set()
    soft_keep = set()
    for inq in (state.get('inquiries') or []):
        if not isinstance(inq, dict):
            continue
        iid = str(inq.get('inquiry_id') or '')
        is_hard = bool(iid and iid in prot_inqs)
        is_active = inq.get('status') not in ('cancelled', 'confirmed')
        if not is_hard and not is_active:
            continue
        bucket = hard_keep if is_hard else soft_keep
        for k in ('created_message_id', 'updated_message_id'):
            if inq.get(k):
                bucket.add(str(inq[k]))
        for fs in (inq.get('field_sources') or {}).values():
            if isinstance(fs, dict):
                bucket.update(str(mid) for mid in (fs.get('message_ids') or []))
    for q in (state.get('quotes') or []):
        if not isinstance(q, dict):
            continue
        qid = str(q.get('quote_id') or '')
        is_hard = bool(qid and qid in prot_quotes)
        is_active = bool(_money_quote_evict_rank(q))
        if not is_hard and not is_active:
            continue
        bucket = hard_keep if is_hard else soft_keep
        for k in ('source_message_id', 'updated_message_id'):
            if q.get(k):
                bucket.add(str(q[k]))
        for fs in (q.get('field_sources') or {}).values():
            if isinstance(fs, dict):
                bucket.update(str(mid) for mid in (fs.get('message_ids') or []))
    return hard_keep, soft_keep


def _trim_money_sources(state, current_mid, target_len, *, allow_soft_drop=True):
    """先按旧到新淘汰未被引用的来源，再不得已时淘汰非核心活跃来源；当前消息与保留集来源始终保留。"""
    sources = state.get('sources')
    if not isinstance(sources, dict) or len(sources) <= target_len:
        return False
    hard_keep, soft_keep = _money_protected_source_ids(state, current_mid)
    keys = list(sources.keys())
    candidates = [
        idx for idx, k in enumerate(keys)
        if k not in hard_keep and (allow_soft_drop or k not in soft_keep)
    ]
    if not candidates:
        return False
    order = sorted(candidates, key=lambda idx: (keys[idx] in soft_keep, idx))
    drop_n = min(len(order), len(keys) - max(1, target_len))
    if drop_n <= 0:
        return False
    drop = {keys[idx] for idx in order[:drop_n]}
    state['sources'] = {k: v for k, v in sources.items() if k not in drop}
    return bool(drop)


def _truncate_money_sources(state, cap, *, skip_mid=None):
    """截断 sources 内超长正文前必须先保存原文完整 SHA-256 摘要，避免截断前缀被误判为完整重放。"""
    sources = state.get('sources')
    if not isinstance(sources, dict):
        return False
    skip_k = str(skip_mid) if skip_mid else ''
    changed = False
    for smid, sv in sources.items():
        if not isinstance(sv, dict) or (skip_k and str(smid) == skip_k):
            continue
        orig_raw = sv.get('source_raw_text')
        if orig_raw is None:
            orig_raw = sv.get('raw_text')
        if isinstance(orig_raw, str) and len(orig_raw) > cap and not sv.get('_raw_text_sha256'):
            sv['_raw_text_sha256'] = hashlib.sha256(orig_raw.encode('utf-8')).hexdigest()
        for tk in ('raw_text', 'source_raw_text', 'transcription', 'ocr_text_raw', 'ocr_text_normalized'):
            if isinstance(sv.get(tk), str) and len(sv[tk]) > cap:
                sv[tk] = sv[tk][:cap]
                changed = True
        if sv.pop('ocr_replacements', None) is not None:
            changed = True
    return changed


def _compact_money_state(state, *, current_mid=None, max_chars=74000):
    """确保资金工作流 state_json 严守 Dify 80KB 单字符串上限，并自动剥离宿主专用 _repo_mq_ledger。

    保留集原则：焦点目标、待答复目标、本轮新建/更新或本轮链接指向的询价/行情及其来源永不淘汰；
    优先剥离冗余 history / 可选空值 / 非活跃历史项，只有在极端超限时才按优先级淘汰最老的非保留项，
    且写回前强制校验 business_quotes / message_quote_links / blocked_inquiries / focus_id 引用完整性。
    """
    if not isinstance(state, dict):
        return '{}'
    state.pop('_repo_mq_ledger', None)
    s_json = _compact_money_json(state)
    if len(s_json) <= max_chars:
        return s_json

    cur_k = str(current_mid) if current_mid else ''
    prot_inqs, prot_quotes, _ = _money_protected_entity_ids(state, current_mid)

    def _active_referenced_quotes():
        refs = set(prot_quotes)
        for inq in (state.get('inquiries') or []):
            if not isinstance(inq, dict) or inq.get('status') in ('cancelled', 'confirmed'):
                continue
            if inq.get('source_quote_id'):
                refs.add(str(inq['source_quote_id']))
            rp = (inq.get('field_sources') or {}).get('rate_pct')
            if isinstance(rp, dict) and rp.get('quote_id'):
                refs.add(str(rp['quote_id']))
        return refs

    def _is_prot_inq(inq):
        return isinstance(inq, dict) and str(inq.get('inquiry_id') or '') in prot_inqs

    def _is_prot_quote(q):
        return isinstance(q, dict) and str(q.get('quote_id') or '') in prot_quotes

    def _prune_orphans():
        live_inq_ids = {
            i.get('inquiry_id') for i in (state.get('inquiries') or [])
            if isinstance(i, dict) and i.get('inquiry_id')
        }
        live_quote_ids = {
            q.get('quote_id') for q in (state.get('quotes') or [])
            if isinstance(q, dict) and q.get('quote_id')
        }
        valid_eids = (
            live_inq_ids
            | {i.get('business_quote_id') for i in (state.get('inquiries') or []) if isinstance(i, dict) and i.get('business_quote_id')}
            | live_quote_ids
            | {q.get('business_quote_id') for q in (state.get('quotes') or []) if isinstance(q, dict) and q.get('business_quote_id')}
        )
        if isinstance(state.get('business_quotes'), dict):
            state['business_quotes'] = {
                k: v for k, v in state['business_quotes'].items()
                if k in valid_eids or (isinstance(v, dict) and v.get('entity_id') in valid_eids)
            }
        if isinstance(state.get('message_quote_links'), dict):
            items_l = list(state['message_quote_links'].items())
            if len(items_l) > 60:
                kept_pairs = items_l[-60:]
                if cur_k and cur_k in state['message_quote_links'] and all(mk != cur_k for mk, _ in kept_pairs):
                    kept_pairs.append((cur_k, state['message_quote_links'][cur_k]))
            else:
                kept_pairs = items_l
            cleaned_links = {}
            for mk, eids in kept_pairs:
                kept_e = [eid for eid in (eids or []) if eid in valid_eids]
                if kept_e:
                    cleaned_links[mk] = kept_e
            state['message_quote_links'] = cleaned_links
        if isinstance(state.get('blocked_inquiries'), dict):
            state['blocked_inquiries'] = {
                k: v for k, v in state['blocked_inquiries'].items() if k in live_inq_ids
            }
        for fk in ('focus_id', 'focus_inquiry_id'):
            if state.get(fk) and state[fk] not in live_inq_ids:
                state[fk] = next(
                    (i['inquiry_id'] for i in reversed(state.get('inquiries') or [])
                     if isinstance(i, dict) and i.get('inquiry_id') and i.get('status') != 'cancelled'),
                    None,
                )
        if state.get('focus_quote_id') and state['focus_quote_id'] not in valid_eids:
            state['focus_quote_id'] = None
        pq = state.get('pending_question')
        if isinstance(pq, dict) and pq.get('target_id') and pq['target_id'] not in live_inq_ids:
            state['pending_question'] = None

    def _trim_amendment_messages(cap):
        am = state.get('amendment_messages')
        if isinstance(am, dict) and len(am) > cap:
            am_items = list(am.items())[-cap:]
            if cur_k and cur_k in am and all(k != cur_k for k, _ in am_items):
                am_items.append((cur_k, am[cur_k]))
            state['amendment_messages'] = dict(am_items)

    # 阶段 1：收敛已取消询价的历史版本列表与过长 history
    inqs = state.get('inquiries')
    if isinstance(inqs, list):
        for inq in inqs:
            if isinstance(inq, dict) and isinstance(inq.get('history'), list):
                if inq.get('status') == 'cancelled':
                    inq['history'] = inq['history'][-2:]
                elif len(inq['history']) > 6:
                    inq['history'] = inq['history'][-6:]
    s_json = _compact_money_json(state)
    if len(s_json) <= max_chars:
        return s_json

    # 阶段 2：保留所有保留集、活跃询价、活跃行情与最近 40 条消息引用的 sources，清理更早已完成消息正文
    sources = state.get('sources')
    if isinstance(sources, dict) and len(sources) > 40:
        hard_keep, soft_keep = _money_protected_source_ids(state, current_mid, prot_inqs, prot_quotes)
        keep_ids = hard_keep | soft_keep
        for inq in (state.get('inquiries') or []):
            if isinstance(inq, dict) and inq.get('status') != 'cancelled':
                for k in ('created_message_id', 'updated_message_id'):
                    if inq.get(k):
                        keep_ids.add(str(inq[k]))
                for fs in (inq.get('field_sources') or {}).values():
                    if isinstance(fs, dict):
                        for mid in (fs.get('message_ids') or []):
                            keep_ids.add(str(mid))
        seen_order = list(state.get('seen_message_ids') or [])
        for mid in seen_order[-40:]:
            keep_ids.add(str(mid))
        state['sources'] = {k: v for k, v in sources.items() if k in keep_ids}
        if isinstance(state.get('seen_message_ids'), list) and len(state['seen_message_ids']) > 120:
            state['seen_message_ids'] = state['seen_message_ids'][-120:]
    s_json = _compact_money_json(state)
    if len(s_json) <= max_chars:
        return s_json

    # 阶段 3：裁剪过长的历史 quotes / collateral_records / issues / ack_proposals / deals（保护保留集）
    if isinstance(state.get('quotes'), list) and len(state['quotes']) > 40:
        ref_q = _active_referenced_quotes()
        state['quotes'] = _evict_by_rank(
            state['quotes'], 40,
            lambda q: _money_quote_evict_rank(q, ref_q),
            protected_fn=_is_prot_quote,
        )
        _prune_orphans()
    if isinstance(state.get('collateral_records'), list) and len(state['collateral_records']) > 25:
        state['collateral_records'] = state['collateral_records'][-25:]
    if isinstance(state.get('issues'), list) and len(state['issues']) > 40:
        state['issues'] = state['issues'][-40:]
    if isinstance(state.get('ack_proposals'), list) and len(state['ack_proposals']) > 10:
        state['ack_proposals'] = state['ack_proposals'][-10:]
    if isinstance(state.get('deals'), list) and len(state['deals']) > 30:
        state['deals'] = state['deals'][-30:]
    s_json = _compact_money_json(state)
    if len(s_json) <= max_chars:
        return s_json

    # 阶段 3b：长会话兜底——淘汰非保留集的已撤单与陈旧已确认询价，保持全部活跃询价与保留集完好
    inqs = state.get('inquiries')
    if isinstance(inqs, list) and len(inqs) > 20:
        active_or_prot = [
            i for i in inqs
            if isinstance(i, dict) and (i.get('status') not in ('cancelled', 'confirmed') or _is_prot_inq(i))
        ]
        confirmed_inqs = [
            i for i in inqs
            if isinstance(i, dict) and i.get('status') == 'confirmed' and not _is_prot_inq(i)
        ]
        cancelled_inqs = [
            i for i in inqs
            if isinstance(i, dict) and i.get('status') == 'cancelled' and not _is_prot_inq(i)
        ]
        keep_confirmed = confirmed_inqs[-15:]
        keep_cancelled = cancelled_inqs[-5:] if len(active_or_prot) + len(keep_confirmed) < 20 else []
        kept_ids = {i.get('inquiry_id') for i in [*active_or_prot, *keep_confirmed, *keep_cancelled]}
        state['inquiries'] = [i for i in inqs if isinstance(i, dict) and i.get('inquiry_id') in kept_ids]
        _trim_amendment_messages(20)
        _prune_orphans()
    s_json = _compact_money_json(state)
    if len(s_json) <= max_chars:
        return s_json

    # 阶段 4：压缩 sources 内超长正文（截断前记录原文 SHA-256 摘要，保证幂等/篡改校验不断裂）
    _truncate_money_sources(state, 240)
    s_json = _compact_money_json(state)
    if len(s_json) <= max_chars:
        return s_json

    # 阶段 4b：在淘汰任何活跃询价之前，先彻底剥离冗余 history / 可选空值 / 非活跃记录与未引用来源
    if isinstance(state.get('inquiries'), list):
        for inq in state['inquiries']:
            if not isinstance(inq, dict):
                continue
            hist = inq.get('history')
            if isinstance(hist, list) and hist:
                if not inq.get('source_quote_id'):
                    for rev in reversed(hist):
                        if not isinstance(rev, dict):
                            continue
                        rp = (rev.get('field_sources') or {}).get('rate_pct')
                        if isinstance(rp, dict) and rp.get('kind') == 'matched_quote' and rp.get('quote_id'):
                            inq['source_quote_id'] = rp['quote_id']
                            break
                compact_hist = []
                for rev in hist:
                    if isinstance(rev, dict) and isinstance(rev.get('changed_fields'), dict) and 'issues' in rev['changed_fields']:
                        compact_hist.append({
                            'version': rev.get('version'),
                            'message_id': rev.get('message_id'),
                            'status': rev.get('status'),
                            'changed_fields': rev['changed_fields'],
                        })
                inq['history'] = compact_hist
    s_json = _compact_money_json(state)
    if len(s_json) <= max_chars:
        return s_json

    core_keep = frozenset({
        'our_account_raw', 'funding_direction', 'huaxia_repo_direction', 'tenor',
        'amount_wan', 'rate_pct', 'counterparty_account_raw',
        'counterparty_institution_raw', 'our_trader_raw', 'counterparty_trader_raw',
    })
    for q in (state.get('quotes') or []):
        if isinstance(q, dict) and isinstance(q.get('fields'), dict):
            q['fields'] = {
                k: v for k, v in q['fields'].items()
                if k in core_keep or (v is not None and v != [] and k != 'additional_conditions')
            }
    if isinstance(state.get('business_quotes'), dict):
        for bq in state['business_quotes'].values():
            if isinstance(bq, dict) and isinstance(bq.get('fields'), dict):
                if bq.get('review_status') != 'needs_clarification':
                    bq['fields'] = {
                        k: v for k, v in bq['fields'].items()
                        if v is not None and v != [] and k != 'additional_conditions'
                    }
                else:
                    bq['fields'] = {
                        k: v for k, v in bq['fields'].items()
                        if k in core_keep or (v is not None and v != [] and k != 'additional_conditions')
                    }
    s_json = _compact_money_json(state)
    if len(s_json) <= max_chars:
        return s_json

    # 先清理全部非保留集的已撤/已确认询价、失效行情、陈旧辅表和未引用来源，仍然不碰任何活跃询价
    if isinstance(state.get('inquiries'), list):
        state['inquiries'] = [
            i for i in state['inquiries']
            if not isinstance(i, dict) or i.get('status') not in ('cancelled', 'confirmed') or _is_prot_inq(i)
        ]
    if isinstance(state.get('quotes'), list):
        state['quotes'] = [
            q for q in state['quotes']
            if not isinstance(q, dict) or _money_quote_evict_rank(q) > 0 or _is_prot_quote(q)
        ]
    _trim_money_sources(state, current_mid, 10, allow_soft_drop=False)
    if isinstance(state.get('collateral_records'), list) and len(state['collateral_records']) > 10:
        state['collateral_records'] = state['collateral_records'][-10:]
    if isinstance(state.get('deals'), list) and len(state['deals']) > 15:
        state['deals'] = state['deals'][-15:]
    if isinstance(state.get('issues'), list) and len(state['issues']) > 15:
        state['issues'] = state['issues'][-15:]
    if isinstance(state.get('ack_proposals'), list) and len(state['ack_proposals']) > 5:
        state['ack_proposals'] = state['ack_proposals'][-5:]
    _trim_amendment_messages(10)
    _prune_orphans()
    s_json = _compact_money_json(state)
    if len(s_json) <= max_chars:
        return s_json

    _truncate_money_sources(state, 100, skip_mid=current_mid)
    s_json = _compact_money_json(state)
    if len(s_json) <= max_chars:
        return s_json

    # 阶段 5：极端超限最终保底——按优先级渐进淘汰最老的非保留集行情/询价/来源，绝不淘汰保留集，每次淘汰后同步清理孤儿引用
    while len(s_json) > max_chars:
        progressed = False
        quotes_list = state.get('quotes')
        inqs_list = state.get('inquiries')
        non_prot_quotes = [q for q in (quotes_list or []) if not _is_prot_quote(q)]
        non_prot_inqs = [i for i in (inqs_list or []) if not _is_prot_inq(i)]
        if isinstance(quotes_list, list) and non_prot_quotes:
            drop_n = max(1, len(non_prot_quotes) // 2)
            ref_q = _active_referenced_quotes()
            new_q = _evict_by_rank(
                quotes_list,
                len(quotes_list) - drop_n,
                lambda q: _money_quote_evict_rank(q, ref_q),
                protected_fn=_is_prot_quote,
            )
            if len(new_q) < len(quotes_list):
                state['quotes'] = new_q
                _prune_orphans()
                progressed = True
        elif isinstance(inqs_list, list) and non_prot_inqs:
            drop_n = max(1, len(non_prot_inqs) // 2)
            new_i = _evict_by_rank(
                inqs_list,
                len(inqs_list) - drop_n,
                _money_inquiry_evict_rank,
                protected_fn=_is_prot_inq,
            )
            if len(new_i) < len(inqs_list):
                state['inquiries'] = new_i
                _prune_orphans()
                progressed = True
        elif isinstance(state.get('sources'), dict) and len(state['sources']) > 1:
            n_src = len(state['sources'])
            drop_n = max(1, n_src // 2)
            progressed = _trim_money_sources(state, current_mid, max(1, n_src - drop_n), allow_soft_drop=True)
        elif isinstance(state.get('collateral_records'), list) and len(state['collateral_records']) > 2:
            state['collateral_records'] = state['collateral_records'][-2:]
            progressed = True
        elif isinstance(state.get('deals'), list) and len(state['deals']) > 2:
            state['deals'] = state['deals'][-2:]
            progressed = True
        elif isinstance(state.get('issues'), list) and len(state['issues']) > 5:
            state['issues'] = state['issues'][-5:]
            progressed = True
        elif isinstance(state.get('amendment_messages'), dict) and len(state['amendment_messages']) > 2:
            before_am = len(state['amendment_messages'])
            _trim_amendment_messages(2)
            progressed = len(state['amendment_messages']) < before_am
        if not progressed:
            break
        s_json = _compact_money_json(state)
    _prune_orphans()
    return _compact_money_json(state)


def _classify_money_entity_types(raw_name, *, default_types):
    s = str(raw_name or '').strip()
    if not s:
        return []
    if _MONEY_PLAN_NUM_RE.search(s):
        return [t for t in default_types if t in ('plan', 'product')] or ['plan', 'product']
    if _MONEY_CORP_INST_RE.search(s):
        return ['institution']
    return list(default_types)


def _build_money_entity_lookup_requests(result_with_state, message=None):
    """在资金 Dify 工作流内部生成按角色和形态裁剪后的 ES 批量查询请求清单。"""
    broker_label_fn = globals().get('broker_label_id')
    if broker_label_fn is None:
        try:
            from huaxia.money_brokers import broker_label_id as broker_label_fn
        except ImportError:
            broker_label_fn = None
    reqs = []
    seen = set()

    def _add_slot(ref, role, raw_val, default_types):
        s = str(raw_val or '').strip()
        if not s or (broker_label_fn and broker_label_fn(s)):
            return
        etypes = _classify_money_entity_types(s, default_types=default_types)
        if not etypes:
            return
        key = ('slot', role, s, tuple(etypes))
        if key in seen:
            return
        seen.add(key)
        reqs.append({'ref': ref, 'role': role, 'raw_text': s, 'entity_types': etypes})

    def _add_bond(ref, bond_item):
        if not isinstance(bond_item, dict):
            return
        code = str(bond_item.get('bond_code') or '').strip()
        market = str(bond_item.get('market') or '').strip()
        name = str(bond_item.get('bond_name_raw') or bond_item.get('bond_name') or '').strip()
        if not code and not name:
            return
        key = ('bond', code, market, name)
        if key in seen:
            return
        seen.add(key)
        reqs.append({
            'ref': ref,
            'role': 'collateral_bond',
            'raw_text': (f'{code}.{market}' if code and market and '.' not in code else code) or name,
            'code': code,
            'market': market,
            'name': name,
            'entity_types': ['bond'],
        })

    state = result_with_state.get('state') if isinstance(result_with_state.get('state'), dict) else {}
    cur_inqs = result_with_state.get('current_results') or []
    cur_ids = {i.get('inquiry_id') for i in cur_inqs if isinstance(i, dict)}
    all_inqs = [*cur_inqs, *(i for i in (state.get('inquiries') or []) if isinstance(i, dict) and i.get('inquiry_id') not in cur_ids)]
    for idx, inq in enumerate(all_inqs, 1):
        if inq.get('status') == 'cancelled':
            continue
        iid = str(inq.get('inquiry_id') or f'inq-{idx}')
        inf = inq.get('fields') or {}
        if inf.get('our_account_raw'):
            _add_slot(f'{iid}#our_account', 'our_account', inf['our_account_raw'], ('product', 'plan', 'institution'))
        if inf.get('counterparty_account_raw'):
            _add_slot(f'{iid}#cp_account', 'counterparty_account', inf['counterparty_account_raw'], ('plan', 'product', 'institution'))
        if inf.get('counterparty_institution_raw'):
            _add_slot(f'{iid}#cp_inst', 'counterparty_institution', inf['counterparty_institution_raw'], ('institution', 'plan', 'product'))

    for c_idx, col in enumerate(result_with_state.get('collateral_results') or [], 1):
        if not isinstance(col, dict):
            continue
        cid = str(col.get('record_id') or f'collateral-{c_idx}')
        if col.get('borrower_account_raw'):
            _add_slot(f'{cid}#borrower', 'our_account', col['borrower_account_raw'], ('product', 'plan', 'institution'))
        if col.get('lender_account_raw'):
            _add_slot(f'{cid}#lender', 'counterparty_account', col['lender_account_raw'], ('plan', 'product', 'institution'))
        for b_idx, b in enumerate(col.get('bond_items') or [], 1):
            _add_bond(f'{cid}#{b_idx}', b)
    return reqs


def _finalize_money_workflow_result(result_with_state, message, security_base_state):
    """在资金 Dify 工作流内部统一完成：多档目标归属核验 + 独立成交账本同步 + ES 定向裁剪请求生成。"""
    if not isinstance(result_with_state, dict) or result_with_state.get('processing_status') == 'security_blocked':
        return result_with_state

    reconcile_fn = globals().get('reconcile_money_target')
    if reconcile_fn is None:
        try:
            from huaxia.repo_parser.targets import reconcile_money_target as reconcile_fn
        except ImportError:
            reconcile_fn = None
    if reconcile_fn is not None and isinstance(security_base_state, dict):
        result_with_state = reconcile_fn(message, security_base_state, result_with_state)
        result_with_state['targets_reconciled'] = True

    sync_deals_fn = globals().get('sync_repo_deals')
    if sync_deals_fn is None:
        try:
            from huaxia.repo_parser.rules import sync_repo_deals as sync_deals_fn
        except ImportError:
            sync_deals_fn = None
    st = result_with_state.get('state')
    if sync_deals_fn is not None and isinstance(st, dict):
        prev_deals = copy.deepcopy((security_base_state or {}).get('deals') or []) if isinstance(security_base_state, dict) else []
        prev_deal_seq = int((security_base_state or {}).get('deal_seq') or 0) if isinstance(security_base_state, dict) else 0
        deal_rule = message.get('deal_condition_rule') if isinstance(message, dict) else None
        sync_deals_fn(
            st,
            result_with_state,
            message,
            prev_deals=prev_deals,
            prev_deal_seq=prev_deal_seq,
            deal_condition_rule=deal_rule,
        )
        result_with_state['deals_synced'] = True

    # 收敛原展示层遗留的押券类型提示抽取，避免宿主 UI 再跑私有正则
    raw_txt = str((message or {}).get('raw_text') or '').strip()
    if raw_txt:
        col_hints = _MONEY_COL_HINT_RE.findall(raw_txt)
        if col_hints:
            result_with_state.setdefault('message_analysis', {})['collateral_type_hints'] = list(dict.fromkeys(col_hints))

    if message.get('ocr_status') == 'ok' and message.get('ocr_text_normalized'):
        ma = result_with_state.setdefault('message_analysis', {})
        ma['ocr_text_raw'] = message.get('ocr_text_raw') or ''
        ma['ocr_text_normalized'] = message.get('ocr_text_normalized') or ''
        ma['transcription'] = message.get('transcription') or ma['ocr_text_normalized']
    elif message.get('ocr_status') == 'failed':
        ocr_issue = {'message_id': str(message.get('message_id', '')), 'code': 'OCR_FAILED'}
        if ocr_issue not in result_with_state.setdefault('issues', []):
            result_with_state['issues'].append(ocr_issue)
        if isinstance(st, dict) and ocr_issue not in st.setdefault('issues', []):
            st['issues'].append(ocr_issue)
        result_with_state['processing_status'] = 'needs_clarification'

    result_with_state['entity_lookup_requests'] = _build_money_entity_lookup_requests(result_with_state, message)
    return result_with_state


def _pack_money_output(result_with_state, *, extra=None):
    res = {k: v for k, v in result_with_state.items() if k != 'state'}
    state = result_with_state.get('state') if isinstance(result_with_state.get('state'), dict) else {}
    mid_str = str(res.get('message_id') or '')
    if 'entity_lookup_requests' not in res:
        res['entity_lookup_requests'] = _build_money_entity_lookup_requests(result_with_state)
    state_json_str = _compact_money_state(state, current_mid=mid_str, max_chars=74000)
    result_json_str = _compact_money_json(res)
    if len(result_json_str) >= 75000:
        res = copy.deepcopy(res)
        if isinstance(res.get('business_records'), list) and len(res['business_records']) > 20:
            res['business_records'] = res['business_records'][-20:]
        result_json_str = _compact_money_json(res)
    packed = {
        'result_json': result_json_str,
        'state_json': state_json_str,
        'processing_status': res.get('processing_status', ''),
        'collateral_results_json': _compact_money_json(res.get('collateral_results', [])),
        'quote_results_json': _compact_money_json(res.get('quote_results', [])),
        'business_records_json': _compact_money_json(res.get('business_records', [])),
        'amendment_results_json': _compact_money_json(res.get('amendment_results', [])),
        'message_analysis_json': _compact_money_json(res.get('message_analysis', {})),
        'deal_results_json': _compact_money_json(res.get('deal_results', [])),
        'entity_lookup_requests_json': _compact_money_json(res.get('entity_lookup_requests', [])),
    }
    if extra:
        packed.update(extra)
    return packed


def _security_context_output(message,state,security):
    # 隔离消息仍返回明确结果，但不写入sources、报价、金额或版本。
    result={'schema_version':'context-1.0','message_id':message['message_id'],
            'conversation_id':message['conversation_id'],'version':state.get('version',0),
            'processing_status':'security_blocked','security':security,
            'source_text_complete':message.get('source_text_complete',True),
            'current_results':[],'final_results':[],'quote_results':[],
            'collateral_results':[],'business_records':[],'amendment_results':[],
            'deal_results':[],'entity_lookup_requests':[],
            'message_analysis':{'intent':'SECURITY_BLOCKED','target_quote_id':None},
            'message_intents':['SECURITY_BLOCKED'],'changes':[],
            'issues':[{'message_id':message['message_id'],'code':'PROMPT_INPUT_BLOCKED'}],
            'state':state}
    return _pack_money_output(result)


def _security_prompt_output(message,state,security):
    return dict(_security_context_output(message,state,security),payload_json='',
                message_json='{}',collateral_mode='no',security_blocked='yes')


def _engine():
    if 'apply_events' in globals():
        return globals()
    from huaxia import context_engine
    return vars(context_engine)


def _context_market_events(message,engine,state=None):
    handler=globals().get('structured_quote_events')
    if handler is None:
        from huaxia.quote_conditions import structured_quote_events as handler
    return handler(message,engine,state)


def _context_collateral_candidate(message, state=None):
    handler=globals().get('cc_candidate')
    if handler is None:
        from huaxia.context_collateral import cc_candidate as handler
    return handler(message, state)


def _funding_handler(name):
    if name in globals():
        return globals()[name]
    from huaxia import funding_blocks
    return getattr(funding_blocks, name)


def _collateral_short(message, state):
    handler = globals().get('cc_short_reply')
    if handler is None:
        from huaxia.context_collateral import cc_short_reply as handler
    return handler(message, state)


def _attach_collateral(output,message,**kwargs):
    handler=globals().get('attach_collateral')
    if handler is None:
        from huaxia.context_collateral import attach_collateral as handler
    return handler(output,message,**kwargs)


def _amendment_handler(name):
    if name in globals():return globals()[name]
    from huaxia import context_amendments
    return getattr(context_amendments,name)


def _match_standard_names(output, master_data_json, message=None):
    handler = globals().get('attach_entity_matches')
    if handler is None:
        from huaxia.context_matching import attach_entity_matches as handler
    return handler(output, master_data_json, message=message)


def _context_collateral_only(candidate):
    # Complete collateral requests have their own account/tenor fields.
    return all(i['kind'] in ('COLLATERAL_REQUEST','COLLATERAL_RESULT','BOND_LIST') for i in candidate['items'])


def _structured_turn(message, state, e):
    """同一入口处理纯文本与 OCR 的可核清单，统一在安全和来源校验之后执行。"""
    if (message['message_id'] in state.get('seen_message_ids', []) or e['_privacy_filtered'](message)
            or re.match(r'^\s*\[withdraw msg\]', message['raw_text'], re.I)):
        return None, None
    text = _guard_handler('cg_strip_broker')(message['raw_text'])
    if _guard_handler('cg_is_single_term_ack')(text):
        return _funding_handler('fb_fact')(message, state, e, 'SINGLE_TERM_ACK'), None
    if (_guard_handler('CG_DEAL_DOCUMENT').search(text)
            and not re.search(r'\d|撤销|取消|作废|更正|改成|改为|确认成交|已成交|成交了|[验对兑]券', text)):
        # 转发或索取成交凭据不等于报户，尤其是以“编号”结尾的短句。
        return _funding_handler('fb_fact')(message, state, e, 'DEAL_DOCUMENT'), None
    special = _funding_handler('fb_structured_turn')(message, state, e, _guard_handler)
    if special is not None:
        separate = (special.get('message_analysis') or {}).pop('collateral_text', None)
        if separate:
            msg = dict(message, raw_text=separate)
            candidate = _context_collateral_candidate(msg)
            if candidate:
                check = globals().get('cc_checked_document')
                review = globals().get('cc_review')
                if check is None:
                    from huaxia.context_collateral import cc_checked_document as check, cc_review as review
                items, errors = check(candidate, msg)
                special['message_items'] = [review(item, errors + ['COLLATERAL_REPLY_TARGET_UNRESOLVED'])[1]
                                            for item in items if item.get('bond_items')]
        return special, None
    # 多档独立行情各带押券限制。先逐行核对完整报价，不能把所有期限当作同一张旧单的筛选条件。
    raw = message['raw_text']
    if ('\n' in raw and re.search(r'押|压|评级|对券', raw)
            and not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal'))
            and not _guard_handler('CG_NONASSERTIVE').search(raw)
            and not re.search(r'撤|改|调整|换券|成交|发单|这笔|那笔|补券', raw)):
        events = _context_market_events(message, e, state) or _funding_handler('fb_offer_events')(message, state, e)
        if events and 2 <= len(events) <= 40 and all(x['event_type'] == 'quote'
                and x['fields'].get('funding_direction') and x['fields'].get('tenor')
                and x['fields'].get('rate_pct') is not None for x in events):
            market = e['apply_events'](message, state, events)
            if market.get('processing_status') == 'ok':
                market['independent_market'] = True
                return market, None
    detail = _context_collateral_candidate(message, state)
    if (detail and not detail.get('mixed') and not any(item.get('bond_items') for item in detail['items'])
            and _context_market_events(message, e, state)):
        # “宽松对券”等库存限定词不单独生成一张送券请求。
        return None, None
    if ((detail and not detail.get('mixed') and _context_collateral_only(detail))
            or (not detail and _collateral_short(message, state))):
        special = e['apply_events'](message, state, [{'event_type': 'collateral'}])
        special.setdefault('message_analysis', {'intent': 'OTHER'})['collateral_only'] = True
    return special, detail


def _guard_handler(name):
    if name in globals():return globals()[name]
    from huaxia import context_guards
    return getattr(context_guards,name)


def _ocr_trace(text):
    handler = globals().get('ocr_normalization_trace')
    if handler is None:
        from huaxia.ocr_normalize import ocr_normalization_trace as handler
    try:
        return handler(text)
    except Exception:  # noqa: BLE001 - normalisation must never block a transcription
        return {'ocr_text_raw': text, 'ocr_text_normalized': text, 'ocr_replacements': []}


def _guard_model_events(parsed,message,state):
    """M1: deterministic post-model guards run before any model event is validated or applied."""
    if not isinstance(parsed,dict) or not isinstance(parsed.get('events'),list):
        return parsed,[]
    events,actions=_guard_handler('cg_guard_events')(parsed['events'],message,state)
    guarded=dict(parsed);guarded['events']=events
    return guarded,actions


def prepare_context(message_json, state_json='{}', history_json='[]', images_present=False, master_data_json='[]'):
    e = _engine()
    # Dify 的可选输入可能以空值传入。统一成默认空列表，非空畸形 JSON 仍交主数据校验。
    if master_data_json is None or master_data_json == '':
        master_data_json = '[]'
    message = json.loads(message_json)
    e['validate_message'](message)
    state = e['load_state'](state_json, message)
    security_base_state = copy.deepcopy(state)
    history = json.loads(history_json or '[]')
    if not isinstance(history, list):
        raise ValueError('HISTORY_ARRAY_REQUIRED')
    # 仅扫描外部不可信输入（当前消息与增量历史）；历史已入库 state 已在先前轮次逐轮校验，避免长会话触达节点上限
    security = _context_security_scan({'message': message, 'history': history})
    if security['verdict'] == 'block':
        output = _security_context_output(message, state, security)
        return dict(output, fast='yes', image_mode='no', message_json='{}', security_base_state_json=json.dumps(security_base_state, ensure_ascii=False), history_json='[]', master_data_json='[]')
    for old in history:
        e['validate_message'](old)
        if old['conversation_id'] != message['conversation_id'] or old['source_account_id'] != message['source_account_id']:
            raise ValueError('CROSS_CONVERSATION_HISTORY')
        if e['_privacy_filtered'](old):
            continue
        if e['_date'](old) in (state['business_date'], e['_date'](message)) and e['_instant'](old) <= e['_instant'](message):
            existing = state['sources'].get(old['message_id'])
            if existing:
                if any((existing.get(k) != old.get(k) for k in ('sender_id', 'message_time', 'message_direction'))):
                    raise ValueError('SOURCE_CONTENT_CHANGED')
                original = existing.get('source_raw_text')
                orig_text = original if original is not None else existing['raw_text']
                new_raw = old.get('source_raw_text') if old.get('source_raw_text') is not None else old['raw_text']
                digest = existing.get('_raw_text_sha256')
                if digest:
                    raw_same = (hashlib.sha256(str(new_raw or '').encode('utf-8')).hexdigest() == digest)
                else:
                    raw_same = (orig_text == new_raw)
                if not raw_same:
                    raise ValueError('SOURCE_CONTENT_CHANGED')
            else:
                e['_record_source'](state, old)
    fast = None
    detail = None
    raw_orig = message['raw_text'].strip()
    raw = _guard_handler('cg_strip_broker')(raw_orig).strip()
    kind = message.get('content_type', 'text')
    has_pic_tag = bool(re.search('\\[/pic/[^\\]]+\\]', raw_orig, re.I))
    text_fast = kind == 'text' and not (has_pic_tag and images_present)
    standalone_terms = re.fullmatch('\\s*(\\d+(?:\\.\\d+)?\\s*(?:kw|k|w|e|亿|万))\\s*[,，]?\\s*(隔夜|O/N|ON|\\d+\\s*(?:[dDmM天日]|个月))\\s*', raw, re.I)
    active = [i for i in state['inquiries'] if i['status'] != 'cancelled']
    direction_question = re.fullmatch('(?:(隔夜|O/N|ON|\\d+\\s*(?:[dDmM天日]|个月))\\s*(\\d+(?:\\.\\d+)?\\s*(?:kw|k|w|e|亿元|万元|亿|万))\\s*[,，]?\\s*)?(?:你)?(出|借)(?:吗|不)[?？]?', raw, re.I)
    special = None
    is_private = e['_privacy_filtered'](message)
    proposal = None
    pure_image = bool(has_pic_tag and not re.sub(r'\[/pic/[^\]]+\]', '', raw_orig, flags=re.I).strip())
    if text_fast and not has_pic_tag:
        special, detail = _structured_turn(message, state, e)
    nonassertive = text_fast and not is_private and _guard_handler('cg_nonassertive_instruction')(raw)
    if special is None and text_fast and (not is_private) and not (message['message_id'] in state.get('seen_message_ids', []) or message['message_id'] in state.get('message_quote_links', {})):
        # 待应答提议: a question with explicit terms on an existing inquiry changes nothing until the other side acknowledges it.
        proposal = _guard_handler('cg_detect_proposal')(message, state, e)
        if proposal and proposal.get('blocked'):
            reason = proposal['blocked']
            warning = ('提议的量价不明确、超出范围或来源不完整，请核对'
                       if reason in ('PROPOSAL_TERMS_UNCLEAR', 'NONASSERTIVE_PROPOSAL')
                       else '提议人与在谈业务或引用不一致，请核对')
            special = _funding_handler('fb_fact')(message, state, e, reason, warning=warning)
            proposal = None
        elif proposal is None and not nonassertive:
            # A question offering terms not yet established is the proposer's offer: same rules as the declarative form.
            offer_text = _guard_handler('cg_question_offer_text')(message, state, e)
            if offer_text:
                message = dict(message, source_raw_text=message.get('source_raw_text') if message.get('source_raw_text') is not None else message['raw_text'], raw_text=offer_text)
                raw = offer_text.strip()
                standalone_terms = re.fullmatch('\\s*(\\d+(?:\\.\\d+)?\\s*(?:kw|k|w|e|亿|万))\\s*[,，]?\\s*(隔夜|O/N|ON|\\d+\\s*(?:[dDmM天日]|个月))\\s*', raw, re.I)
                direction_question = None
    if special is not None:
        pass
    elif nonassertive and (proposal is None or _guard_handler('CG_CONDITION').search(raw)
                         or _guard_handler('CG_NEGATED').search(raw)):
        special = e['apply_events'](message, state, [{'event_type': 'noop'}])
        proposal = None
    elif proposal is not None:
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
        fast['message_analysis'] = {'intent': 'OTHER', 'target_quote_id': None, 'candidate_quote_ids': [], 'target_resolution': 'pending_proposal', 'reply_to_message_id': message.get('reply_to_message_id'), 'pending_proposal': proposal}
        fast['amendment_results'] = []
    elif text_fast and (not is_private) and (not re.match('^\\s*\\[withdraw msg\\]', raw, re.I)):
        special = _amendment_handler('am_special')(message, state, e)
    if proposal is not None:
        pass
    elif special is not None:
        fast = special
    elif message['message_id'] in state.get('seen_message_ids', []) or message['message_id'] in state.get('message_quote_links', {}) or any((q.get('source_message_id') == message['message_id'] for q in state['quotes'])):
        fast = e['apply_events'](message, state, [])
    elif (kind in ('image', 'mixed') or has_pic_tag) and (not images_present):
        targets = [i for i in active if message.get('conversation_type') != 'group' or message['message_direction'] == 'sent' or i.get('counterparty_sender_id') in (None, message['sender_id'])]
        # 只有占位符时只冻结隐式确认，不逐笔改版本或重发历史询价。
        events = [] if pure_image else [{'event_type': 'ambiguous', 'target_id': i['inquiry_id'], 'reason': 'IMAGE_ORIGINAL_MISSING'} for i in targets]
        state = e['apply_events'](message, state, events or [{'event_type': 'noop'}])['state']
        state['issues'].append({'message_id': message['message_id'], 'code': 'IMAGE_ORIGINAL_MISSING'})
        state.setdefault('blocked_inquiries', {}).update({i['inquiry_id']: message['message_id'] for i in active if message.get('conversation_type') != 'group' or message['message_direction'] == 'sent' or i.get('counterparty_sender_id') in (None, message['sender_id'])})
        fast = e['_state_output'](state, [], message, 'needs_clarification')
        if pure_image:
            fast['message_analysis'] = {'intent': 'OTHER', 'observation_only': True, 'fact_kind': 'MISSING_IMAGE'}
    elif is_private:
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
        fast['privacy_filtered'] = True
        fast['state'].setdefault('sources', {}).get(message['message_id'], {})['privacy_filtered'] = True
    elif re.match('^\\s*\\[withdraw msg\\]', raw, re.I):
        fast = _amendment_handler('am_withdraw_quote')(message, state, e)
    elif text_fast and _guard_handler('cg_third_party_ask')(raw):
        # "上家是哪家" / "你家2.93e等哪家~": a question about a third party carries no action -> no model call, no change (cf. G8).
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and active and re.fullmatch('[\\w（）()\\- \\t]*?(?:等待|等(?!于|级|额|份))[ \\t]*[\\w（）()\\-]+[。！!~～]?', raw) and (not re.search('改|换|加|减|发|借|出|利率|金额|利息|期限|^\\s*\\d', raw)) and (not e['_source_tenors'](raw)) and (not e['_amounts'](raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and active and re.fullmatch('(?:(?:刚才|刚刚|之前|已经)?(?:说|他说|对方说)?(?:已经|已)?还[钱款]了?|(?:我|我们)?(?:去)?(?:看|查|核实|确认)(?:一下|下))[。！!~～]?', raw):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif (text_fast and not e['_source_tenors'](raw) and not e['_rates'](raw)
          and e['_collateral_label'](re.sub('^(?:我|我们)?(?:押|压)?', '', raw).replace(' ', ''))):
        fast = e['apply_events'](message, state, [{'event_type': 'collateral'}])
    elif text_fast and len(active) == 1 and (len(e['_amounts'](raw)) == 1) and re.fullmatch('(?:只剩|改为|改成|减到|减至|合计|总计)\\s*\\d+(?:\\.\\d+)?\\s*(?:kw|k|w|e|亿元|万元|亿|万)[。！!~～]?', raw, re.I) and (not raw.startswith('只剩') or message['message_direction'] == 'received'):
        fast = e['apply_events'](message, state, [{'event_type': 'update', 'target_id': active[0]['inquiry_id'], 'fields': {'amount_wan': e['_amounts'](raw)[0]}}])
    elif text_fast and standalone_terms and (len(active) <= 1):
        values = e['_amounts'](standalone_terms[1])
        fields = {'amount_wan': values[0], 'tenor': e['_tenor'](standalone_terms[2])}
        event = {'event_type': 'update' if active else 'open', 'fields': fields}
        if active:
            event['target_id'] = active[0]['inquiry_id']
        fast = e['apply_events'](message, state, [event])
    elif text_fast and direction_question and (len(active) <= 1):
        fields = {'funding_direction': e['_direction_from_source'](message, 'sender')}
        if direction_question[1]:
            fields.update(tenor=e['_tenor'](direction_question[1]), amount_wan=e['_amounts'](direction_question[2])[0])
        event = {'event_type': 'update' if active else 'open', 'fields': fields}
        if active:
            event['target_id'] = active[0]['inquiry_id']
        fast = e['apply_events'](message, state, [event, {'event_type': 'question', 'question_field': 'acceptance'}])
    elif text_fast and re.fullmatch('(?:隔夜|O/N|ON|\\d+\\s*[dDmM天日])?\\s*(?:还有(?:吗|不)?|还出(?:吗|不)?|有吗|有不)[?？~～]?', raw, re.I):
        fast = e['apply_events'](message, state, [{'event_type': 'question', 'question_field': 'unknown'}])
    elif text_fast and re.search('拆\\s*[一二三四五六七八九两0-9]+\\s*笔', raw) and (not e['_amounts'](raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'question', 'question_field': 'unknown'}])
    elif text_fast and re.fullmatch('\\d+[?？]?', raw) and (not ((state.get('pending_question') or {}).get('question_field') == 'amount_wan' and (state.get('pending_question') or {}).get('target_id'))):
        fast = e['apply_events'](message, state, [{'event_type': 'ack'}])
    elif text_fast and (_guard_handler('cg_is_ack')(raw) or _guard_handler('cg_is_invitation')(raw)
                        or re.fullmatch('(?:早早?|谢谢|稍等)(?:[，,\\s~～!！。]*)', raw, re.I)):
        # 应答语通用口径: an acknowledgement never reaches the model; its meaning comes from the most recent content (am_finalize).
        fast = e['apply_events'](message, state, [{'event_type': 'ack'}])
    elif text_fast and (not state['inquiries']) and (not state['quotes']) and (not re.search('借|出|回购|隔夜|券|\\d|账户|户|利率|金额|价格|资金|整量|散量|早还|宽松', raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    if fast is None and text_fast:
        try:
            events = _context_market_events(message, e, state)
            if events is None and detail and not detail.get('mixed') and _context_collateral_only(detail):
                events = [{'event_type': 'collateral'}]
            if events is None:
                handler = globals().get('context_fast_events')
                if handler is None:
                    from huaxia.context_fast_rules import context_fast_events as handler
                events = handler(message, state, e)
            if events is None and not detail:
                events = _funding_handler('fb_offer_events')(message, state, e)
            if events is not None:
                proposal = e['apply_events'](message, state, events)
                if proposal['processing_status'] == 'ok':
                    fast = proposal
        except (ValueError, TypeError, KeyError, IndexError):
            pass
    if fast:
        missing = not images_present and (kind in ('image', 'mixed') or bool(re.search('\\[/pic/[^\\]]+\\]', raw, re.I)))
        if not (fast.get('message_analysis') or {}).get('observation_only') and not fast.get('independent_market'):
            fast = _attach_collateral(fast, message, candidate=detail, images_missing=missing)
        _funding_handler('fb_annotate_quotes')(fast, message, state, e)
        fast = _amendment_handler('am_finalize')(fast, message)
        fast = _match_standard_names(fast, master_data_json, message)
        fast = _finalize_money_workflow_result(fast, message, security_base_state)
        return _pack_money_output(
            fast,
            extra={
                'fast': 'yes',
                'image_mode': 'yes' if (kind in ('image', 'mixed') or (images_present and bool(re.search(r'\[/pic/[^\]]+\]', raw, re.I)))) else 'no',
                'security_base_state_json': _compact_money_state(
                    copy.deepcopy(security_base_state),
                    current_mid=security_base_state.get('last_message_id'),
                    max_chars=70000,
                ),
                'message_json': _compact_money_json(message),
                'history_json': _compact_money_json(history),
                'master_data_json': master_data_json if isinstance(master_data_json, str) else _compact_money_json(master_data_json),
            },
        )
    return {
        'fast': 'no',
        'image_mode': 'yes' if (kind in ('image', 'mixed') or (images_present and bool(re.search(r'\[/pic/[^\]]+\]', raw, re.I)))) else 'no',
        'security_base_state_json': _compact_money_state(
            copy.deepcopy(security_base_state),
            current_mid=security_base_state.get('last_message_id'),
            max_chars=70000,
        ),
        'result_json': '{}',
        'state_json': _compact_money_state(state, current_mid=message.get('message_id'), max_chars=70000),
        'processing_status': '',
        'message_json': _compact_money_json(message),
        'history_json': _compact_money_json(history),
        'master_data_json': master_data_json if isinstance(master_data_json, str) else _compact_money_json(master_data_json),
        'collateral_results_json': '[]',
        'quote_results_json': '[]',
        'business_records_json': '[]',
        'amendment_results_json': '[]',
        'message_analysis_json': '{}',
        'deal_results_json': '[]',
        'entity_lookup_requests_json': '[]',
    }


def prepare_prompt(message_json, state_json, history_json='[]', ocr_output='', security_base_state_json=''):
    e = _engine()
    message = json.loads(message_json)
    state = json.loads(state_json)
    original_state = json.loads(security_base_state_json) if security_base_state_json else copy.deepcopy(state)
    history = json.loads(history_json or '[]')
    security = _context_security_scan({'message': message, 'history': history, 'ocr_output': ocr_output})
    if security['verdict'] == 'block':
        return _security_prompt_output(message, original_state, security)
    has_ocr_text = isinstance(ocr_output, str) and bool(ocr_output.strip())
    needs_ocr = (
        message.get('content_type') in ('image', 'mixed')
        or bool(re.search(r'\[/pic/[^\]]+\]', str(message.get('raw_text') or ''), re.I))
    )
    if needs_ocr and (not has_ocr_text):
        return _security_prompt_output(message, original_state, {'rule_version': 'prompt-security-1.0', 'verdict': 'block', 'rule_ids': ['OCR_TRANSCRIPTION_MISSING'], 'findings': []})
    if ocr_output:
        ocr_failed = False
        transcription = ''
        try:
            value = _unwrap_model_json_text(ocr_output)
            doc = json.loads(value)
            if not isinstance(doc, dict):
                raise ValueError('TRANSCRIPTION_REQUIRED')
            raw_tr = doc.get('transcription')
            if not isinstance(raw_tr, str) or not raw_tr.strip():
                raise ValueError('TRANSCRIPTION_REQUIRED')
            transcription = raw_tr.strip()
        except (ValueError, TypeError):
            ocr_failed = True
        if ocr_failed:
            message['ocr_status'] = 'failed'
            non_pic_text = re.sub(r'\[/(?:pic|face)/[^\]]+\]', '', str(message.get('raw_text') or ''), flags=re.I).strip()
            if not non_pic_text:
                if not isinstance(original_state, dict) or 'inquiries' not in original_state:
                    original_state = e['load_state'](original_state, message)
                e['_record_source'](original_state, message)
                if message['message_id'] not in original_state.get('seen_message_ids', []):
                    original_state.setdefault('seen_message_ids', []).append(message['message_id'])
                issue = {'message_id': message['message_id'], 'code': 'OCR_FAILED'}
                original_state.setdefault('issues', []).append(issue)
                out_fail = e['_state_output'](original_state, [], message, 'needs_clarification')
                if issue not in out_fail.setdefault('issues', []):
                    out_fail['issues'].append(issue)
                out_fail['message_analysis'] = {
                    'intent': 'OTHER',
                    'target_quote_id': None,
                    'candidate_quote_ids': [],
                    'target_resolution': 'OCR_FAILED',
                    'reason': '图片转录失败（OCR_FAILED），坏转录未送模型，需人工查看原图',
                }
                packed = _pack_money_output(
                    out_fail,
                    extra={
                        'payload_json': '',
                        'message_json': _compact_money_json(message),
                        'collateral_mode': 'no',
                        'security_blocked': 'yes',
                    },
                )
                return packed
        else:
            message['source_raw_text'] = message['raw_text']
            # OCR 转录同义词归一化（只作用于 OCR 文本，聊天原文保留在 source_raw_text）；留痕原文与替换明细。
            trace = _ocr_trace(transcription)
            transcription = trace['ocr_text_normalized'] or transcription
            message['ocr_text_raw'] = trace['ocr_text_raw']
            message['ocr_text_normalized'] = trace['ocr_text_normalized']
            message['ocr_replacements'] = trace['ocr_replacements']
            message['raw_text'] = (message['raw_text'] + '\n' + transcription).strip()
            message['transcription'] = transcription
            message['ocr_status'] = 'ok'
    payload = e['model_prompt_payload'](message, state, history)
    payload['business_records'] = list(_amendment_handler('am_sync')(state).values())
    payload['reference'] = {'reply_to_message_id': message.get('reply_to_message_id'), 'reply_reference': e['_message_model_view'](message).get('reply_reference')}
    raw = message['raw_text']
    collateral = bool(re.search('(?:验|兑|对|看)(?:一下|一波|看|对)?券|债券(?:代码|清单)|证券代码|券码|折扣|折算|券.*(?:通过|过了|没过)|\\b\\d{6,12}\\.[A-Za-z]{2,4}\\b', raw))
    if collateral:
        payload['collateral_context'] = state.get('collateral_records', [])[-5:]
    payload = e['_model_projection'](payload)
    return {'payload_json': json.dumps(payload, ensure_ascii=False), 'message_json': json.dumps(message, ensure_ascii=False), 'collateral_mode': 'yes' if collateral else 'no', 'security_blocked': 'no', **{key: '' for key in _MONEY_END_KEYS}}


def contextual_result(model_output, message_json, state_json, master_data_json='[]', security_base_state_json=''):
    message = json.loads(message_json)
    e = _engine()
    state = e['load_state'](state_json, message)
    security_base_state = json.loads(security_base_state_json) if security_base_state_json else copy.deepcopy(state)
    try:
        parsed_for_scan, repeated = _decode_event_output(model_output)
    except (ValueError, TypeError):
        parsed_for_scan, repeated = model_output, False
    security = _context_security_scan({'message': message, 'raw_model_output': model_output, 'model_output': parsed_for_scan})
    if security['verdict'] == 'block':
        return _security_context_output(message, security_base_state, security)
    parsed_for_scan, guard_actions = _guard_model_events(parsed_for_scan, message, state)
    if repeated:
        guard_actions.append('REPEATED_EVENT_DOCUMENT')
    proposed_events = parsed_for_scan.get('events', []) if isinstance(parsed_for_scan, dict) else []
    special, detail = _structured_turn(message, state, e)
    if special is None and isinstance(proposed_events, list) and detail is None:
        special = _funding_handler('fb_check_payment')(message, state, e, _guard_handler, proposed_events)
    if special is None:
        special = _amendment_handler('am_special')(message, state, e, model_events=proposed_events)
    if special is not None:
        if not (special.get('message_analysis') or {}).get('observation_only') and not special.get('independent_market'):
            special = _attach_collateral(special, message, candidate=detail)
        _funding_handler('fb_annotate_quotes')(special, message, state, e)
        special = _amendment_handler('am_finalize')(special, message)
        special = _match_standard_names(special, master_data_json, message)
        if guard_actions:
            special.setdefault('message_analysis', {})['model_guard_actions'] = guard_actions
        special = _finalize_money_workflow_result(special, message, security_base_state)
        return _pack_money_output(special)
    structured = _context_market_events(message, e, state)
    parsed_input = {'events': structured} if structured is not None else parsed_for_scan
    output = e['finish_context'](parsed_input, message, state)
    items = parsed_for_scan.get('collateral_items') if isinstance(parsed_for_scan, dict) else None
    result = json.loads(output['result_json'])
    result['state'] = json.loads(output['state_json'])
    result = _attach_collateral(result, message, model_items=items, candidate=detail)
    _funding_handler('fb_annotate_quotes')(result, message, state, e)
    result = _amendment_handler('am_finalize')(result, message)
    result = _match_standard_names(result, master_data_json, message)
    if guard_actions:
        result.setdefault('message_analysis', {})['model_guard_actions'] = guard_actions
    result = _finalize_money_workflow_result(result, message, security_base_state)
    return _pack_money_output(result)
