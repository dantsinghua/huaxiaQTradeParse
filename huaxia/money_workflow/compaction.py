"""资金工作流状态压缩、实体查表、输出打包与 Prompt 视图预算裁剪。"""

import copy
import hashlib
import json
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.identity import (
        collateral_own_account, counterparty_org_text, slot_entity_matches, slot_entity_type,
    )
    from huaxia.workflow_wire import (
        loads_workflow_field, pack_workflow_field, pack_workflow_object, restore_workflow_object,
        workflow_side_json,
    )

def _unwrap_model_json_text(raw):
    """Strip Dify 1.x / 0.15 reasoning wrappers (<details ...>...</details>, <think>...</think>) and paired markdown fences."""
    if not isinstance(raw, str):
        return raw
    s = raw.strip()
    while s:
        low = s.lower()
        if low.startswith('<think') and (len(low) == 6 or low[6] in ('>', ' ', '\t', '\n', '\r')):
            open_end = s.find('>')
            close = low.find('</think>', open_end + 1 if open_end >= 0 else 6)
            if open_end < 0 or close < 0:
                raise ValueError('INCOMPLETE_THINK_WRAPPER')
            s = s[close + 8:].strip()
            continue
        if low.startswith('<details') and (len(low) == 8 or low[8] in ('>', ' ', '\t', '\n', '\r')):
            open_end = s.find('>')
            close = low.find('</details>', open_end + 1 if open_end >= 0 else 8)
            if open_end < 0 or close < 0:
                raise ValueError('INCOMPLETE_REASONING_WRAPPER')
            s = s[close + 10:].strip()
            continue
        break
    fence = '```'
    if s.startswith(fence):
        if not s.endswith(fence) or len(s) < 6:
            raise ValueError('UNCLOSED_CODE_FENCE')
        inner = s[3:-3]
        if inner[:4].lower() == 'json' and (len(inner) == 4 or inner[4].isspace() or inner[4] in '{['):
            inner = inner[4:]
        return inner.strip()
    if s.endswith(fence):
        raise ValueError('UNOPENED_CODE_FENCE')
    if s.startswith(('{', '[')) and s.endswith('`'):
        trimmed = s.rstrip('`')
        trailing = len(s) - len(trimmed)
        if 1 <= trailing <= 2 and trimmed.rstrip().endswith(('}', ']')):
            s = trimmed.rstrip()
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
    r'^(?:[^\u4e00-\u9fff\n]|[\u4e00-\u9fff](?![\u4e00-\u9fff]))*[\u4e00-\u9fff]{2}'
    r'[^\n]*(?:'
    r'(?:\d|[零〇一二两三四五六七八九十百千万])\s*号|'
    r'(?:\d|[零〇一二两三四五六七八九十])\s*期|'
    r'资管计划|信托计划|理财产品|持有期|定开|'
    r'\d[A-Za-z]?$)',
    re.MULTILINE,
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


def _money_quote_active(quote):
    return quote.get('status') not in ('cancelled', 'withdrawn') and not quote.get('superseded_by_quote_id')


def _money_protected_entity_ids(state, current_mid):
    """计算最高优先级保留集：焦点目标、待答复目标、活跃成交/上文/待确认提议/阻断/押券关联实体及本轮关联实体。"""
    cur_k = str(current_mid) if current_mid else ''
    raw_refs = set()
    raw_refs.update(state.get('active_offer_ids') or [])
    raw_refs.update((state.get('conversation_focus') or {}).get('group_ids') or [])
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
    # 活跃 deals / last_content / ack_proposals / blocked_inquiries / collateral_records 引用实体不可孤儿化。
    for deal in (state.get('deals') or []):
        if isinstance(deal, dict) and deal.get('status') not in ('cancelled', 'withdrawn'):
            for dk in ('inquiry_id', 'quote_id', 'business_quote_id'):
                if deal.get(dk):
                    raw_refs.add(str(deal[dk]))
    last_c = state.get('last_content')
    if isinstance(last_c, dict):
        for lk in ('inquiry_id', 'target_inquiry_id', 'quote_id'):
            if last_c.get(lk):
                raw_refs.add(str(last_c[lk]))
        for lid in (last_c.get('inquiry_ids') or []):
            if lid:
                raw_refs.add(str(lid))
    for prop in (state.get('ack_proposals') or []):
        if isinstance(prop, dict):
            for pk in ('inquiry_id', 'quote_id'):
                if prop.get(pk):
                    raw_refs.add(str(prop[pk]))
            for pid in (prop.get('inquiry_ids') or []):
                if pid:
                    raw_refs.add(str(pid))
    if isinstance(state.get('blocked_inquiries'), dict):
        for bi in state['blocked_inquiries']:
            if bi:
                raw_refs.add(str(bi))
    for col in (state.get('collateral_records') or []):
        if isinstance(col, dict) and col.get('status') not in ('cancelled', 'withdrawn'):
            for ck in ('inquiry_id', 'target_inquiry_id'):
                if col.get(ck):
                    raw_refs.add(str(col[ck]))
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


def _money_protected_source_ids(state, current_mid, prot_inqs=None, prot_quotes=None):
    """返回 (hard_keep, soft_keep)：hard_keep 为本轮与保留集实体的来源（永不优先淘汰），soft_keep 为其余活跃询价/行情来源。"""
    if prot_inqs is None or prot_quotes is None:
        prot_inqs, prot_quotes, _ = _money_protected_entity_ids(state, current_mid)
    hard_keep = {str(current_mid)} if current_mid else set()
    last_c = state.get('last_content')
    if isinstance(last_c, dict):
        for lk in ('message_id', 'via_target_message_id'):
            if last_c.get(lk):
                hard_keep.add(str(last_c[lk]))
    for prop in (state.get('ack_proposals') or []):
        if isinstance(prop, dict) and prop.get('message_id'):
            hard_keep.add(str(prop['message_id']))
    for deal in (state.get('deals') or []):
        if isinstance(deal, dict) and deal.get('status') not in ('cancelled', 'withdrawn'):
            for dk in ('source_message_id', 'confirm_message_id'):
                if deal.get(dk):
                    hard_keep.add(str(deal[dk]))
    for col in (state.get('collateral_records') or []):
        if isinstance(col, dict) and col.get('status') not in ('cancelled', 'withdrawn'):
            if col.get('source_message_id'):
                hard_keep.add(str(col['source_message_id']))
            for cmid in (col.get('source_message_ids') or []):
                if cmid:
                    hard_keep.add(str(cmid))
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
        for k in ('created_message_id', 'updated_message_id', 'pledge_message_id'):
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
        is_active = _money_quote_active(q)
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


def _compact_money_state(state, *, current_mid=None, max_chars=74000, preserve_input=False):
    """只清理不再需要的历史。活跃记录、来源和关联表超长时使用可还原快照。"""
    if not isinstance(state, dict):
        return '{}'
    state = restore_workflow_object(state, 'state')
    state = {k: v for k, v in state.items() if k != '_repo_mq_ledger'}
    # 规则与模型分支有时会在解除待核时初始化空表。没有阻断项时统一省略，
    # 避免相同业务状态在下一轮得到两份不同的输入。
    if not preserve_input and isinstance(state.get('blocked_inquiries'), dict):
        existing_iids = {
            i.get('inquiry_id') for i in (state.get('inquiries') or [])
            if isinstance(i, dict) and i.get('inquiry_id')
        }
        cleaned_blocked = {k: v for k, v in state['blocked_inquiries'].items() if k in existing_iids}
        if cleaned_blocked:
            state['blocked_inquiries'] = cleaned_blocked
        else:
            state.pop('blocked_inquiries', None)
    raw = _compact_money_json(state)
    if len(raw) <= max_chars:
        return raw

    # 无论 preserve_input 真假，超限时均优先无损压缩；压缩后仍超预算再走按需裁剪降级。
    if preserve_input:
        try:
            return pack_workflow_object(state, 'state', max_chars)
        except ValueError:
            pass
    else:
        prot_i0, prot_q0, prot_b0 = _money_protected_entity_ids(state, current_mid)
        hard0, active0 = _money_protected_source_ids(state, current_mid, prot_i0, prot_q0)
        try:
            return pack_workflow_object(
                state, 'state', max_chars, allow_bare_index=False,
                keep_ids=prot_i0 | prot_q0 | prot_b0,
                keep_sources=hard0, active_sources=active0,
            )
        except ValueError:
            pass

    # 调用方可能继续用当前状态生成结果或在失败后重试，不能原地改写。
    state = copy.deepcopy(state)
    prot_inqs, prot_quotes, prot_bqs = _money_protected_entity_ids(state, current_mid)
    inqs = state.get('inquiries') or []
    for i in inqs:
        if i.get('status') not in ('cancelled', 'confirmed') or i.get('inquiry_id') in prot_inqs:
            refs = [i.get('source_quote_id'), ((i.get('field_sources') or {}).get('rate_pct') or {}).get('quote_id')]
            prot_quotes.update(str(q) for q in refs if q)
        history = i.get('history')
        if isinstance(history, list) and len(history) > 6:
            i['history'] = history[-6:]

    def keep_recent(items, key, active, protected, window):
        keep = {row.get(key) for row in items if active(row)} | protected
        if window > 0:
            older = [row for row in items if row.get(key) not in keep]
            keep.update(row.get(key) for row in older[-window:])
        return [row for row in items if row.get(key) in keep]

    def _prune_window(st_obj, inq_window, quote_window):
        st_obj['inquiries'] = keep_recent(
            st_obj.get('inquiries') or [], 'inquiry_id',
            lambda i: i.get('status') not in ('cancelled', 'confirmed'), prot_inqs, inq_window,
        )
        st_obj['quotes'] = keep_recent(
            st_obj.get('quotes') or [], 'quote_id', _money_quote_active, prot_quotes, quote_window,
        )
        live_inqs = {i['inquiry_id'] for i in st_obj['inquiries'] if i.get('inquiry_id')}
        if isinstance(st_obj.get('money_price_memory'), dict):
            scope = [st_obj.get(k) for k in ('source_account_id', 'conversation_id', 'business_date')]
            live_keys = {json.dumps([*scope, iid], ensure_ascii=False) for iid in live_inqs}
            st_obj['money_price_memory'] = {k: v for k, v in st_obj['money_price_memory'].items() if k in live_keys}
        live = live_inqs | {q['quote_id'] for q in st_obj['quotes'] if q.get('quote_id')}
        for item in st_obj['inquiries'] + st_obj['quotes']:
            if item.get('business_quote_id'):
                live.add(item['business_quote_id'])
        registry = st_obj.get('business_quotes')
        if isinstance(registry, dict):
            st_obj['business_quotes'] = {
                k: v for k, v in registry.items()
                if k in live or (isinstance(v, dict) and v.get('entity_id') in live)
            }
            live.update(st_obj['business_quotes'])
        links = st_obj.get('message_quote_links')
        if isinstance(links, dict):
            st_obj['message_quote_links'] = {
                mid: [target for target in ids if target in live]
                for mid, ids in links.items() if ids and any(target in live for target in ids)
            }
        if isinstance(st_obj.get('blocked_inquiries'), dict):
            st_obj['blocked_inquiries'] = {k: v for k, v in st_obj['blocked_inquiries'].items() if k in live_inqs}
            if not preserve_input and not st_obj['blocked_inquiries']:
                st_obj.pop('blocked_inquiries')
        if isinstance(st_obj.get('resolved_entities'), dict):
            re_cache = st_obj['resolved_entities']
            live_acct_names = set()
            for row in [*(st_obj.get('inquiries') or []), *(st_obj.get('deals') or [])]:
                if isinstance(row, dict):
                    rf = row.get('fields') or {}
                    for ak in ('our_account_raw', 'counterparty_account_raw', 'counterparty_institution_raw'):
                        if rf.get(ak):
                            live_acct_names.add(str(rf[ak]).strip())
            accts_in = re_cache.get('accounts') if isinstance(re_cache.get('accounts'), dict) else {}
            kept_accts = {
                k: v for k, v in accts_in.items()
                if not live_acct_names or k.partition('|')[2] in live_acct_names
            }
            bonds_in = re_cache.get('bonds') if isinstance(re_cache.get('bonds'), dict) else {}
            if len(kept_accts) > 32:
                kept_accts = dict(list(kept_accts.items())[-32:])
            kept_bonds = dict(list(bonds_in.items())[-32:]) if len(bonds_in) > 32 else dict(bonds_in)
            if kept_accts or kept_bonds:
                st_obj['resolved_entities'] = {'accounts': kept_accts, 'bonds': kept_bonds}
            else:
                st_obj.pop('resolved_entities', None)
        for key in ('focus_id', 'focus_inquiry_id', 'focus_quote_id'):
            if st_obj.get(key) and st_obj[key] not in live:
                st_obj[key] = None
        if (st_obj.get('pending_question') or {}).get('target_id') not in live_inqs | {None}:
            st_obj['pending_question'] = None

        hard_s, active_s = _money_protected_source_ids(st_obj, current_mid, prot_inqs, prot_quotes)
        keep_sources = hard_s | active_s | set(st_obj.get('message_quote_links') or {})
        seen = st_obj.get('seen_message_ids') or []
        # 引擎维护自己的消息幂等窗口，不能在传输时把尚在窗口内的早期消息误作新消息。
        keep_sources.update(seen)
        if isinstance(st_obj.get('sources'), dict):
            st_obj['sources'] = {k: v for k, v in st_obj['sources'].items() if k in keep_sources}
        if isinstance(st_obj.get('amendment_messages'), dict):
            amendments = st_obj['amendment_messages']
            keep_am = set(list(amendments)[-20:]) | hard_s
            st_obj['amendment_messages'] = {k: v for k, v in amendments.items() if k in keep_am}
        for key, window in (('issues', 40), ('ack_proposals', 10)):
            if isinstance(st_obj.get(key), list):
                st_obj[key] = st_obj[key][-window:]
        return hard_s, active_s

    hard, active = _prune_window(state, 15, 10)
    raw_pruned = _compact_money_json(state)
    if len(raw_pruned) <= max_chars:
        return raw_pruned
    for inq_w, q_w in ((8, 5), (4, 2), (0, 0)):
        hard, active = _prune_window(state, inq_w, q_w)
        raw_pruned = _compact_money_json(state)
        if len(raw_pruned) <= max_chars:
            return raw_pruned
    pack_kw = dict(
        keep_ids=prot_inqs | prot_quotes | prot_bqs,
        keep_sources=hard,
        active_sources=active,
    )
    try:
        return pack_workflow_object(state, 'state', max_chars, allow_bare_index=False, **pack_kw)
    except ValueError:
        pass
    if _truncate_money_sources(state, 240, skip_mid=current_mid):
        try:
            return pack_workflow_object(state, 'state', max_chars, allow_bare_index=False, **pack_kw)
        except ValueError:
            pass
    _truncate_money_sources(state, 240)
    return pack_workflow_object(state, 'state', max_chars, allow_bare_index=True, **pack_kw)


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

    def _add_slot(ref, role, raw_val):
        s = str(raw_val or '').strip()
        if not s or (broker_label_fn and broker_label_fn(s)):
            return
        kind = slot_entity_type(role)
        if not kind:
            return
        key = ('slot', role, s)
        if key in seen:
            return
        seen.add(key)
        reqs.append({'ref': ref, 'role': role, 'raw_text': s, 'entity_types': [kind]})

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
    mid = str((message or {}).get('message_id') or result_with_state.get('message_id') or '').strip()
    touched_ids = set()
    for ch in result_with_state.get('changes') or ():
        if isinstance(ch, dict):
            if ch.get('inquiry_id'):
                touched_ids.add(str(ch['inquiry_id']))
            if ch.get('target_id'):
                touched_ids.add(str(ch['target_id']))
    for dl in result_with_state.get('deal_results') or ():
        if isinstance(dl, dict) and dl.get('inquiry_id'):
            if not mid or str(dl.get('created_message_id') or '') == mid or str(dl.get('updated_message_id') or '') == mid:
                touched_ids.add(str(dl['inquiry_id']))
    persisted = state.get('resolved_entities') if isinstance(state.get('resolved_entities'), dict) else {}
    p_accounts = persisted.get('accounts') if isinstance(persisted.get('accounts'), dict) else {}
    slot_match_fn = globals().get('slot_entity_matches') or slot_entity_matches

    def _slot_cached(role, raw_val):
        s = str(raw_val or '').strip()
        if not s or not p_accounts:
            return False
        hit = p_accounts.get(f'{role}|{s}')
        return bool(
            isinstance(hit, dict)
            and hit.get('entity_id')
            and hit.get('match_status') != 'ambiguous'
            and slot_match_fn(role, hit)
        )

    for idx, inq in enumerate(all_inqs, 1):
        if inq.get('status') == 'cancelled':
            continue
        iid = str(inq.get('inquiry_id') or f'inq-{idx}')
        inf = inq.get('fields') or {}
        untouched_settled = (
            bool(mid)
            and inq.get('status') in ('confirmed', 'done', 'closed')
            and iid not in touched_ids
            and str(inq.get('created_message_id') or '') != mid
            and str(inq.get('updated_message_id') or '') != mid
        )
        our_acc = inf.get('our_account_raw')
        if not (untouched_settled and _slot_cached('our_account', our_acc)):
            _add_slot(f'{iid}#our_account', 'our_account', our_acc)
        cp_org = counterparty_org_text(inf)
        if not (untouched_settled and _slot_cached('counterparty_institution', cp_org)):
            _add_slot(f'{iid}#cp_inst', 'counterparty_institution', cp_org)

    for c_idx, col in enumerate(result_with_state.get('collateral_results') or [], 1):
        if not isinstance(col, dict):
            continue
        cid = str(col.get('record_id') or f'collateral-{c_idx}')
        _add_slot(f'{cid}#our_account', 'our_account', collateral_own_account(col, all_inqs))
        for b_idx, b in enumerate(col.get('bond_items') or [], 1):
            _add_bond(f'{cid}#{b_idx}', b)
    return reqs


def _pack_money_output(result_with_state, *, extra=None):
    res = {k: v for k, v in result_with_state.items() if k != 'state'}
    for row_key in ('business_rows', 'money_rows', 'money_row_links'):
        res.setdefault(row_key, [])
    state = result_with_state.get('state') if isinstance(result_with_state.get('state'), dict) else {}
    # 首轮忽略、来源错误等短路也须带空成交集合；不能借此重跑成交同步。
    preserve = (res.get('processing_status') in ('security_blocked', 'duplicate')
                or str((res.get('message_analysis') or {}).get('ignored_reason') or '').startswith('REFERENCE_'))
    if state and 'deals' not in state and not preserve:
        state = dict(state, deals=[])
    mid_str = str(res.get('message_id') or '')
    if 'entity_lookup_requests' not in res:
        res['entity_lookup_requests'] = _build_money_entity_lookup_requests(result_with_state)
    state_json_str = _compact_money_state(
        state, current_mid=mid_str, max_chars=74000,
        preserve_input=preserve,
    )
    result_json_str = pack_workflow_object(res, 'result', 74999)
    packed = {
        'result_json': result_json_str,
        'state_json': state_json_str,
        'processing_status': res.get('processing_status', ''),
        'collateral_results_json': workflow_side_json(res.get('collateral_results', [])),
        'quote_results_json': workflow_side_json(res.get('quote_results', [])),
        'business_records_json': workflow_side_json(res.get('business_records', [])),
        'amendment_results_json': workflow_side_json(res.get('amendment_results', [])),
        'message_analysis_json': workflow_side_json(res.get('message_analysis', {})),
        'deal_results_json': workflow_side_json(res.get('deal_results', [])),
        'entity_lookup_requests_json': workflow_side_json(res.get('entity_lookup_requests', [])),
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


def _unpack_master_data_field(master_data_json):
    if isinstance(master_data_json, str) and '_hx_archive_v1' in master_data_json:
        try:
            return loads_workflow_field(master_data_json, 'master_data')
        except ValueError:
            return loads_workflow_field(master_data_json, 'master')
    return master_data_json


def _safe_money_passthrough_field(value, kind, fallback='[]'):
    """Dify 慢路下游节点已直连 start.history_json / start.master_data_json，pre 节点透传副本超 75KB 时安全降级，避免阻断。"""
    try:
        return pack_workflow_field(value, kind)
    except ValueError:
        return fallback


def _money_model_view(payload):
    """把模型可见的编号按本轮出现顺序缩写。业务文本、户名和传给下游的主键保持原值。"""
    aliases, refs, counts = {}, {}, {}
    current = (payload.get('current_message') or {}).get('message_id')
    if isinstance(current, str) and current:
        aliases[('msg', current)] = 'msg-0'
        refs['msg-0'] = current

    def bind(kind, value):
        if not isinstance(value, str) or not value:
            return value
        # 焦点、目标与业务记录都可能指向同一个询价或报价。消息、会话和参与方各自独立。
        key = (kind if kind in ('msg', 'room', 'user') else 'entity', value)
        if key not in aliases:
            counts[kind] = counts.get(kind, 0) + 1
            alias = f'{kind}-{counts[kind]}'
            aliases[key] = alias
            refs[alias] = value
        return aliases[key]

    for table, column, kind in (
        ('inquiries', 'inquiry_id', 'inq'), ('quotes', 'quote_id', 'quote'),
        ('business_records', 'quote_id', 'business'), ('collateral_context', 'record_id', 'record'),
    ):
        for row in payload.get(table) or ():
            if isinstance(row, dict):
                bind(kind, row.get(column))
    for row in payload.get('business_records') or ():
        if isinstance(row, dict) and row.get('entity_id'):
            et = row.get('entity_type')
            if et == 'quote':
                bind('quote', row['entity_id'])
            elif et == 'inquiry':
                bind('inq', row['entity_id'])

    def project(item, key='', proof=False):
        if isinstance(item, dict):
            return {name: project(value, name, key == 'field_sources')
                    for name, value in sorted(item.items())}
        if isinstance(item, list):
            return [project(v, key, proof) for v in item]
        if not isinstance(item, str) or not item:
            return item
        if key.endswith(('message_id', 'message_ids')) or proof:
            return bind('msg', item)
        if key.endswith('conversation_id'):
            return bind('room', item)
        if key.endswith(('sender_id', 'source_account_id')):
            return bind('user', item)
        if key == 'business_quote_id':
            return bind('business', item)
        if key.endswith(('quote_id', 'quote_ids')):
            return bind('quote', item)
        if key.endswith(('inquiry_id', 'inquiry_ids')):
            return bind('inq', item)
        if key in ('focus_id', 'target_id', 'entity_id', 'record_id', 'ref') or key.endswith((
                'deal_id', 'deal_ids', 'collateral_id')):
            return bind('entity', item)
        return item

    view = project(payload)
    # 当前轮与参考上下文分开，最后一条始终是待解析消息。
    if 'current_message' in view:
        view['current_message'] = view.pop('current_message')
    return view, refs


def _money_restore_events(parsed, refs):
    """只还原事件协议的目标和证据编号。无效引用不能按缺省目标继续执行。"""
    if not isinstance(parsed, dict) or not isinstance(parsed.get('events'), list):
        return parsed

    if not isinstance(refs, dict) or any(
        not isinstance(v, str) or not v.strip() for v in refs.values()
    ):
        raise ValueError('SOURCE_ID_INVALID')

    def restore(ref, allowed):
        if not isinstance(ref, str) or ref not in refs or ref.partition('-')[0] not in allowed:
            raise ValueError('SOURCE_ID_INVALID')
        return refs[ref]

    targets = ('inq', 'quote', 'business', 'record', 'entity')
    sources = ('msg', 'quote', 'business')

    def evidence(value):
        if isinstance(value, dict):
            item = dict(value)
            for key in ('message_ids', 'source_message_ids', 'message_id'):
                if key in item:
                    item[key] = evidence(item[key])
            if item.get('quote_id'):
                item['quote_id'] = restore(item['quote_id'], ('quote', 'business', 'entity'))
            return item
        if isinstance(value, list):
            return [restore(v, sources) for v in value]
        return restore(value, sources)

    events = []
    for obj in parsed['events']:
        if not isinstance(obj, dict):
            events.append(obj)
            continue
        # 可选属性为 null 表示缺省。清空字段由 clear_fields 表达，数值 0 和 False 保留。
        event = {k: v for k, v in obj.items() if v is not None or k == 'event_type'}
        if 'target_id' in event:
            event['target_id'] = restore(event['target_id'], targets)
        if 'source_message_ids' in event:
            event['source_message_ids'] = evidence(event['source_message_ids'])
        if isinstance(event.get('field_sources'), dict):
            event['field_sources'] = {k: evidence(v) for k, v in event['field_sources'].items()
                                      if v is not None}
        if isinstance(event.get('fields'), dict):
            event['fields'] = {k: v for k, v in event['fields'].items() if v is not None}
        events.append(event)
    return dict(parsed, events=events)


def _money_ref_scope(message, refs, state_json):
    # 校验节点间的数据是否来自本轮，防止错接旧表。编号字典不进入模型提示。
    scope = [message.get(k) for k in ('source_account_id', 'conversation_id', 'message_id')]
    state = state_json if isinstance(state_json, str) else _compact_money_json(state_json)
    scope.append(hashlib.sha256(state.encode()).hexdigest())
    data = json.dumps([scope, refs], sort_keys=True, ensure_ascii=True, separators=(',', ':'))
    return hashlib.sha256(data.encode()).hexdigest()


def _money_bound_refs(packet, message, state_json):
    data = loads_workflow_field(packet, 'model_refs')
    if not isinstance(data, dict) or not isinstance(data.get('refs'), dict):
        raise ValueError('SOURCE_ID_INVALID')
    refs = data['refs']
    if (refs.get('msg-0') != message.get('message_id')
            or data.get('scope') != _money_ref_scope(message, refs, state_json)):
        raise ValueError('SOURCE_ID_INVALID')
    return refs


# 行内本地模型上下文 8192 token：系统提示 + Dify 注入的结构化输出模板 + 输入数据 + 输出上限(1536) 必须落在窗口内。
# 资金事件节点输入数据预算 2000 token，验券节点（提示词与模板更长）预算 1200 token。
MONEY_PROMPT_TOKEN_BUDGET = 2000

MONEY_COLLATERAL_PROMPT_TOKEN_BUDGET = 1200


def _prompt_token_estimate(text):
    """Qwen 系分词器经验值：中文约 0.7 token/字，ASCII/JSON 约 0.3 token/字符。"""
    cjk = len(re.findall('[\u4e00-\u9fff]', text))
    return int(cjk * 0.7 + (len(text) - cjk) * 0.3)


def _money_prompt_json(payload, state, message, limit=None, *, model_refs=None):
    """仅缩小模型可见的历史，显式引用、待答目标和焦点不得被近期对象挤出。"""
    hard_limit = 74999 if limit is None else limit
    token_budget = (MONEY_COLLATERAL_PROMPT_TOKEN_BUDGET if payload.get('collateral_context') is not None
                    else MONEY_PROMPT_TOKEN_BUDGET)

    def fits(text):
        if limit is not None:
            return len(text) <= limit
        return _prompt_token_estimate(text) <= token_budget

    def encode(view):
        if model_refs is not None:
            view, refs = _money_model_view(view)
            model_refs.clear()
            model_refs.update(refs)
        return _compact_money_json(view)

    raw = encode(payload)
    if fits(raw):
        return raw
    ref = message.get('reply_reference')
    reply = message.get('reply_to_message_id') or (ref.get('message_id') if isinstance(ref, dict) else None)
    pins = {message.get('target_quote_id'), state.get('focus_id'), state.get('focus_quote_id'),
            state.get('focus_inquiry_id'), (state.get('pending_question') or {}).get('target_id')}
    pins.update(state.get('active_offer_ids') or [])
    pins.update((state.get('conversation_focus') or {}).get('group_ids') or [])
    if reply:
        pins.update((state.get('message_quote_links') or {}).get(reply) or ())
    pins.discard(None)
    pins.discard('')
    for row in payload.get('business_records') or ():
        if row.get('quote_id') in pins or (reply and reply in (row.get('message_ids') or ())):
            if row.get('entity_id'):
                pins.add(row['entity_id'])
    # 首轮提示已定位的询价在二次裁剪时仍依赖原报价，不能只保留询价本身。
    for inquiry in state.get('inquiries') or ():
        if (inquiry.get('inquiry_id') in pins or inquiry.get('business_quote_id') in pins
                or (reply and reply in (inquiry.get('created_message_id'), inquiry.get('updated_message_id')))):
            rate = (inquiry.get('field_sources') or {}).get('rate_pct') or {}
            pins.update(v for v in (inquiry.get('inquiry_id'), inquiry.get('business_quote_id'),
                                    inquiry.get('source_quote_id'), rate.get('quote_id')) if v)

    def pinned(row):
        return (any(row.get(k) in pins for k in ('quote_id', 'entity_id', 'inquiry_id', 'business_quote_id'))
                or bool(reply and (row.get('message_id') == reply or row.get('source_message_id') == reply
                                   or reply in (row.get('message_ids') or ())
                                   or reply in (row.get('source_message_ids') or ())))
                or bool(row.get('record_id') and any(
                    b.get(k) and b[k] in message['raw_text'] for b in row.get('bond_items') or []
                    for k in ('bond_code', 'bond_name_raw'))))

    view = dict(payload, context_truncated=True)
    for recent in (12, 8, 6, 4, 2, 1, 0):
        for key in ('business_records', 'recent_messages', 'quotes', 'inquiries', 'collateral_context'):
            rows = payload.get(key)
            if isinstance(rows, list):
                view[key] = [row for i, row in enumerate(rows) if i >= len(rows) - recent or pinned(row)]
        raw = encode(view)
        if fits(raw):
            return raw
    if len(raw) <= hard_limit:
        return raw
    raise ValueError('WORKFLOW_PROMPT_TOO_LARGE')
