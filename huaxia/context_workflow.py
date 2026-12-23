"""Pure Code-node adapters for contextual Dify workflow."""
import copy
import hashlib
import json
import re

if 'amount_expression_spans' not in globals():
    from huaxia.amount_expression import amount_expression_spans, amount_token_view, AMOUNT_UNIT_PATTERN

if 'message_scope' not in globals():
    from huaxia.message_scope import _SCOPE_WITHDRAWN, message_scope, scope_history, scope_reply
if 'conversation_commit' not in globals():
    from huaxia.conversation_state import (
        conversation_commit, conversation_reference_issue, conversation_plan, conversation_part, conversation_finish_units,
    )

if 'slot_entity_type' not in globals():
    from huaxia.identity import collateral_own_account, counterparty_org_text, slot_entity_matches, slot_entity_type

if 'pack_workflow_object' not in globals():
    from huaxia.workflow_wire import (
        loads_workflow_field, loads_workflow_object, pack_workflow_field, pack_workflow_object,
        restore_workflow_object, workflow_side_json, validate_money_deal_changes,
    )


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


def _finalize_money_workflow_result(result_with_state, message, security_base_state, master_data_json='[]', *, fast_path=True):
    """在同一节点按顺序确定归属、核验主数据、同步成交、生成两种业务视图。"""
    if not isinstance(result_with_state, dict) or result_with_state.get('processing_status') == 'security_blocked':
        return result_with_state

    if message.get('business_ranges'):
        result_with_state.setdefault('message_analysis', {})['business_ranges'] = message['business_ranges']
    if 'project_money_workflow_rows' in globals():
        reconcile_fn = globals()['reconcile_money_target']
        snapshot_type = globals()['_MoneyMasterSnapshot']
        enrich_fn = globals()['enrich_repo_result_with_fuzzy_entities']
        project_fn = globals()['project_money_workflow_rows']
        sync_deals_fn = globals()['sync_repo_deals']
        pledge_fn = globals()['supplement_pledge_list']
    else:
        from huaxia.repo_parser.fuzzy_enrichment import (
            _MoneyMasterSnapshot as snapshot_type, enrich_repo_result_with_fuzzy_entities as enrich_fn,
        )
        from huaxia.repo_parser.money_rows import project_money_workflow_rows as project_fn
        from huaxia.repo_parser.rules import supplement_pledge_list as pledge_fn, sync_repo_deals as sync_deals_fn
        from huaxia.repo_parser.targets import reconcile_money_target as reconcile_fn
    if isinstance(security_base_state, dict):
        result_with_state = reconcile_fn(message, security_base_state, result_with_state)
        result_with_state['targets_reconciled'] = True
    try:
        master = json.loads(master_data_json) if isinstance(master_data_json, str) else master_data_json
    except (ValueError, TypeError):
        # 标准名称校验统一记录 MASTER_DATA_INVALID，失效快照不得用来修改询价。
        master = None
    resolved = {}
    # 空命中列表表示已取数。没有该字段的旧版名称目录只参与标准名核对；若 state 已有跨轮持久化实体则恢复。
    if isinstance(master, dict) and isinstance(master.get('fuzzy_matches'), list):
        result_with_state, resolved = enrich_fn(
            result_with_state, message=message, fuzzy_service=snapshot_type(master, message),
            previous_collaterals=(security_base_state or {}).get('collateral_records'),
        )
    elif isinstance(result_with_state.get('state'), dict) and result_with_state['state'].get('resolved_entities'):
        resolved = snapshot_type.resolve_persisted(result_with_state, message)
    st = result_with_state.get('state')
    if isinstance(st, dict):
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
        if result_with_state.get('deal_results'):
            # 口头确认本身也可以被送券或撤成交引用。保留被确认的询价及成交原号。
            business = {i['inquiry_id']: i.get('business_quote_id') for i in st.get('inquiries') or []}
            links = st.setdefault('message_quote_links', {}).setdefault(message['message_id'], [])
            for deal in result_with_state['deal_results']:
                qid = business.get(deal.get('inquiry_id'))
                iid = deal.get('inquiry_id')
                closed = [d for d in st.get('deals') or [] if d.get('inquiry_id') == iid and d.get('status') == 'confirmed']
                filled = round(sum(d['fields'].get('amount_wan') or 0 for d in closed), 8)
                for collection in (st.get('inquiries'), result_with_state.get('current_results'), result_with_state.get('final_results')):
                    for item in collection or []:
                        if item.get('inquiry_id') == iid:
                            original = item['fields'].get('amount_wan')
                            item.update(filled_amount_wan=filled, remaining_amount_wan=(
                                round(original - filled, 8) if original is not None else None))
                if qid and qid not in links:
                    links.append(qid)
                if deal.get('status') != 'confirmed' or deal.get('source_message_id') != message['message_id']:
                    continue
                siblings = [d for d in st.get('deals') or [] if d.get('inquiry_id') == deal.get('inquiry_id')]
                if len(siblings) != 1:
                    continue
                for collection in (st.get('collateral_records'), result_with_state.get('collateral_results')):
                    for doc in collection or []:
                        if (doc.get('inquiry_id') == deal.get('inquiry_id') and not doc.get('deal_id')
                                and doc.get('status') not in ('withdrawn', 'cancelled') and not doc.get('issues')):
                            doc.update(deal_id=deal['deal_id'], deal_version=deal['version'])
        result_with_state['deals_synced'] = True
        if result_with_state.pop('_supplement_pledge', False) and not result_with_state.get('deal_results'):
            pledge_fn(st, result_with_state, message)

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

    # 观察、验券和目标不唯一的路径不会提交新业务，展示副本仍使用原登记。禁止借此解除待核。
    if isinstance(st, dict) and st.get('business_quotes'):
        link = _amendment_handler('am_link_inquiry_views')
        for name in ('current_results', 'final_results'):
            link(result_with_state.get(name), st['business_quotes'])
    if isinstance(st, dict) and st.get('last_message_id') == message.get('message_id'):
        conversation_commit(st, message, result_with_state, 'money', before=security_base_state)
    result_with_state = _match_standard_names(result_with_state, master_data_json, message)
    result_with_state['entity_lookup_requests'] = _build_money_entity_lookup_requests(result_with_state, message)
    project_fn(message, result_with_state, es_resolved=resolved, fast_path=fast_path)
    return result_with_state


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


def _engine():
    # 读状态的提示节点也需要同一份内核。用所有节点都会读的状态函数判断内联环境，
    # 避免把仅供预处理和合并的提交函数及整条分笔链带入只读提示节点。
    if '_state_output' in globals():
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


def _volume_change_notice(text):
    """只通知加减量、尚未报数。其他要素或追问留给原解析路径。"""
    if not _guard_handler('cg_no_numeric_volume_change')({'raw_text': text}):
        return False
    rest = _guard_handler('CG_VOLUME_CHANGE').sub(' ', text)
    rest = re.sub(r'我方|本方|我们|我|这边|这笔|老板|老师|准备|打算|计划|稍等|稍候|等会儿?|等下|'
                  r'等一等|等一下|等等|一会儿?|待会儿?|稍后|晚点|一下|请|先|再|要|想|了|哈', '', rest)
    return not re.search(r'[^\s,，。.!！~～、]', rest)


def _verification_ack_without_target(message, state):
    """先区分验券话题与明确结果，再用现有券单归属规则核实是否只有一只可答的券。"""
    if message.get('reply_snapshot') is not None or not _guard_handler('cg_unbound_verification_ack')(message, {}):
        return False
    records = state.get('collateral_records') or []
    if not records:
        return True
    select = globals().get('cc_select_parent')
    if select is None:
        from huaxia.context_collateral import cc_select_parent as select
    parent, _ = select(records, message, {'kind': 'COLLATERAL_RESULT', 'short_scope': 'one', 'bond_items': []},
                       state=state)
    return not parent or len(parent.get('bond_items') or []) != 1


def _money_needs_historical_reference(text, message, state, e):
    """历史指令须能指向真实发生的原消息，否则也不能误改当日焦点。"""
    # “昨天那笔不改，今天另借”只对本日有动作。先排除否定和维持原状的分句。
    if not re.search(r'昨天|昨日|前天|前日|上一?个?交易日', text):
        return False
    text = ' '.join(_guard_handler('cg_action_clauses')(text))
    if not re.search(r'昨天|昨日(?!中债)|前天|前日|上一?个?交易日', text):
        return False
    if not re.search(r'改|更正|写错|调(?:整|到|为|量)|换(?:户|成|为)|撤|取消|作废|成交|(?i:\bdone\b)'
                     r'|(?:增|加|减|降|涨|多发|少发|上浮|下浮|调高|调低)\s*(?:少|加)?\s*\d'
                     r'|[+＋\-－]\s*\d+(?:\.\d+)?\s*(?i:bp|kw?|亿|万|元|w|e)', text):
        return False
    ref, _, error = _amendment_handler('am_reference')(message)
    if error or not ref or (state.get('business_date') or '') >= e['_date'](message):
        return True
    # 已归档原文时，仍可由本会话保留的业务链接核对引用。
    return not (ref in (state.get('sources') or {}) or (state.get('message_quote_links') or {}).get(ref)
                or any(ref in (doc.get('source_message_ids') or []) for doc in state.get('collateral_records') or ()))


def _structured_turn(message, state, e):
    """同一入口处理纯文本与 OCR 的可核清单，统一在安全和来源校验之后执行。"""
    if (message['message_id'] in state.get('seen_message_ids', []) or e['_privacy_filtered'](message)
            or re.match(r'^\s*\[withdraw msg\]', message['raw_text'], re.I)):
        return None, None
    text = _guard_handler('cg_strip_broker')(message['raw_text'])
    # 期限数字与单位被换行或制表符隔开时，不能将相邻栏或下一条报价拼成期限。
    if e['_broken_tenor'](text):
        return _funding_handler('fb_fact')(
            message, state, e, 'TENOR_INVALID', warning='期限数字与单位分行或分栏，请核对',
        ), None
    if _money_needs_historical_reference(text, message, state, e):
        return _funding_handler('fb_fact')(
            message, state, e, 'HISTORICAL_REFERENCE_REQUIRED',
            warning='跨日修改请引用原消息，当前未变更任何单据',
        ), None
    if re.search(r'[\n；;。]', text) and re.search(r'通过|没过|可押|打折|折扣|过了', text):
        detail = _context_collateral_candidate(message, state)
        if detail and detail.get('mixed') and any(i['kind'] == 'COLLATERAL_RESULT' for i in detail['items']):
            lines = [line.strip() for line in re.split(r'[\n；;。]', text)
                     if e['_source_tenors'](line) and e['_direction_from_source'](dict(message, raw_text=line), 'sender')]
            if len(lines) == 1:
                # 旧券单的引用只属于回复片段，独立行情不能继承它的资金要素。
                fragment = dict(message, raw_text=lines[0], source_raw_text=message.get('source_raw_text', message['raw_text']))
                for key in ('reply_to_message_id', 'reply_reference', 'reply_snapshot'):
                    fragment.pop(key, None)
                quote = _funding_handler('_fb_new_tenor_or_reply')(fragment, state, e, _guard_handler, lines[0])
                if quote and quote.get('independent_market') and quote.get('quote_results'):
                    e['_record_source'](quote['state'], message)
                    return quote, detail
    if _verification_ack_without_target(message, state):
        return _funding_handler('fb_fact')(message, state, e, 'COLLATERAL_ACK', ordinary_reply=True), None
    if (_volume_change_notice(text) and message.get('source_text_complete') is not False
            and not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot',
                                                'target_quote_id', 'target_ordinal'))):
        return _funding_handler('fb_fact')(message, state, e, 'VOLUME_CHANGE_NOTICE', ordinary_reply=True), None
    if _guard_handler('cg_is_single_term_ack')(text):
        return _funding_handler('fb_fact')(message, state, e, 'SINGLE_TERM_ACK'), None
    # 单期限消息中的非法金额已经占有该数字。即使没有方向或问号也以金额错误为准，
    # 不能让模型再补成合法本金或当作利率。含多段行情或押券要素时交原来的分段校验。
    if (len(text) <= 160 and not re.search(r'[\n;；]|验券|押券|面额|折扣|票面|约定号|期限改',text)
            and re.search(r'[万亿元ＫＷＥkwe]',text,re.I) and len(e['_source_tenors'](text)) == 1):
        amounts, invalid = amount_expression_spans(text)
        if not amounts and len(invalid) == 1:
            a, b = invalid[0]
            if re.search(AMOUNT_UNIT_PATTERN,amount_token_view(text[a:b]),re.I):
                return _funding_handler('fb_fact')(
                    message, state, e, 'AMOUNT_WAN_NOT_IN_SOURCE',
                    warning='金额不满足最低单位或格式不完整，请核实金额后重新报价',
                ), None
    if state.get('deals') and re.search(r'改|调|更正|加|减', text):
        trade = _amendment_handler('am_deal_amount')(message, state, e)
        if trade is not None:
            return trade, None
    if _amendment_handler('am_explicit_proposal_acceptance')(message, state):
        return e['apply_events'](message, state, [{'event_type': 'ack'}]), None
    if state.get('quotes') and re.search(r'改|调整|调至', text):
        changed = _amendment_handler('am_current_offer_change')(message, state, e)
        if changed is not None:
            return changed, None
    if state.get('quotes') and re.search(r'[押压]', text) and not re.search(r'撤|改|换|调|[?？]|如果|要是|[没不]', text):
        # 只给出承接金额和押品时也须在本轮完整原档中间核验适用性。
        if re.fullmatch(r'(?:我(?:方|们)?)?(?:要|来|拿|接|收|给我)\s*[\d.+＋kwWeE亿元万\s]+[，, ]*[押压][A-Za-z+＋\-\u4e00-\u9fff]+[。！!]*', text, re.I):
            return e['apply_events'](message, state, [{'event_type': 'noop'}]), None
    if state.get('quotes') and re.search(r'撤|取消|停报|作废|不报|收回|withdraw', text, re.I):
        withdraw = globals().get('withdraw_funding_offer')
        if withdraw is None:
            from huaxia.repo_parser.targets import withdraw_funding_offer as withdraw
        withdrawn = withdraw(message, state)
        if withdrawn is not None:
            return withdrawn, None
    if (len(state.get('inquiries') or []) > 1 and state.get('business_date') == e['_date'](message)
            and _guard_handler('cg_negotiated_focus')(message, state)):
        # 仍交由应答、自确认和归属校验决定成交，不依靠模型指定最后一笔。
        return e['apply_events'](message, state, [{'event_type': 'noop'}]), None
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
    # 业务输入保留在 sources。模型对同一笔金额冲突的自然语言描述不作为持久状态键。
    if any(isinstance(x, dict) and x.get('event_type') == 'ambiguous' for x in events):
        raw = message.get('raw_text') or ''
        engine = _engine()
        active = [i for i in state.get('inquiries') or [] if i.get('status') != 'cancelled']
        opened = [x for x in events if isinstance(x, dict) and x.get('event_type') == 'open']
        if (len(active) + len(opened) == 1 and message.get('source_text_complete') is not False
                and len(set(engine['_amounts'](raw))) > 1 and len(engine['_source_tenors'](raw)) <= 1
                and len(set(engine['_rates'](raw))) <= 1):
            for event in events:
                if not isinstance(event, dict) or event.get('event_type') != 'ambiguous':
                    continue
                reason = event.get('reason')
                if (isinstance(reason, str) and not re.fullmatch(r'[A-Z][A-Z_0-9]*(?::\d+)?', reason)
                        and reason not in raw and re.search(r'金额|数量|本金|amount|volume', reason, re.I)
                        and not re.search(r'利率|价格|账户|户名|方向|期限|交易员|多笔|撤|取消|风险|清算|'
                                          r'rate|account|direction|tenor|trader|cancel|risk', reason, re.I)):
                    event['reason'] = 'CONFLICTING_AMOUNT_REQUIRES_CLARIFICATION'
    guarded=dict(parsed);guarded['events']=events
    return guarded,actions


def _money_ignored_source(engine, state, message, reason):
    """只保留原文摘要用于校验历史，防止旧资讯以后被当成报价依据。"""
    engine['_record_source'](state, message, bind_peer=False)
    item = state['sources'][message['message_id']]
    original = item.pop('source_raw_text', None)
    if reason == 'WITHDRAWN_COPY' and message.get('withdrawn_message_id'):
        item['withdrawn_message_id'] = message['withdrawn_message_id']
    item.update(raw_text='', ignored_reason=reason,
                _raw_text_sha256=hashlib.sha256(str(original or '').encode('utf-8')).hexdigest())


def _money_ignored(message, state, reason, *, withdrawal_ref=None):
    engine = _engine()
    mid = message['message_id']
    status = 'ok'
    prior = state.get('sources', {}).get(mid) or {}
    withdrawn = False
    seen = mid in state['seen_message_ids'] or mid in state.get('message_quote_links', {})
    if withdrawal_ref and not seen and state.get('collateral_records'):
        # 只有 pre 已校验日期、会话和来源的原消息号可执行撤回，副本正文不送回业务解析。
        records = state['collateral_records']
        previous = [r for r in records if r.get('withdrawn_message_id') == mid]
        targets = [r for r in records if withdrawal_ref in (r.get('source_message_ids') or [])]
        if previous:
            # 撤回消息离开短期去重窗口后，也不能重用这个编号去撤另一张清单。
            if any(r.get('withdrawn_source_message_id') != withdrawal_ref
                   or r.get('request_sender_id') != message['sender_id']
                   or r.get('request_direction') != message['message_direction'] for r in previous):
                reason = 'REFERENCE_ID_CONFLICT'
            else:
                seen = True
        elif targets:
            withdraw = globals().get('cc_withdraw')
            if withdraw is None:
                from huaxia.context_collateral import cc_withdraw as withdraw
            if (any(mid in (r.get('source_message_ids') or []) for r in records)
                    or len(targets) > 1 and (message.get('target_record_id') or message.get('collateral_record_id'))):
                reason = 'REFERENCE_TARGET_CONFLICT'
            elif (engine['_privacy_filtered'](message) or state.get('last_message_time')
                    and engine['_instant'](message) < engine['_instant']({'message_time': state['last_message_time']})):
                reason = 'REFERENCE_UNRESOLVED'
            else:
                handled, issues = withdraw(records, dict(message, reply_to_message_id=withdrawal_ref))
                withdrawn = handled and not issues
                if not withdrawn:
                    reason = 'REFERENCE_TARGET_CONFLICT'
    rejected = reason.startswith('REFERENCE_')
    if rejected:
        # 拒收事实仅写本轮诊断。保留此前的待答、身份、会话游标和空态的原始形状。
        status = 'needs_clarification'
    elif seen:
        original = message.get('source_raw_text') or ''
        snapshot = (hashlib.sha256(json.dumps(message['reply_snapshot'], ensure_ascii=False, sort_keys=True).encode()).hexdigest()
                    if message.get('reply_snapshot') else None)
        same = (prior.get('_raw_text_sha256') == hashlib.sha256(original.encode('utf-8')).hexdigest()
                and all(prior.get(k) == message.get(k) for k in ('sender_id', 'message_time', 'message_direction'))
                and (reason != 'WITHDRAWN_COPY' or prior.get('snapshot_digest') == snapshot
                     and all(prior.get(k) == message.get(k) for k in (
                    'withdrawn_message_id', 'reply_to_message_id', 'reply_reference', 'target_record_id',
                    'collateral_record_id', 'list_revision'))))
        status = 'duplicate' if same or not prior else 'needs_clarification'
    else:
        _money_ignored_source(engine, state, message, reason)
        state['version'] += 1
        state['last_message_id'] = mid
        if not state.get('last_message_time') or engine['_instant'](message) >= engine['_instant']({'message_time': state['last_message_time']}):
            state['last_message_time'] = message['message_time']
        state['seen_message_ids'] = (state['seen_message_ids'] + [mid])[-200:]
        state['pending_question'] = None
        state['last_content'] = {'kind': 'other', 'message_id': mid}
        state['ack_proposals'] = []
        for key, source in list(state['sources'].items()):
            if source.get('ignored_reason') and key not in state['seen_message_ids']:
                del state['sources'][key]
    out = engine['_state_output'](state, [], message, status)
    for group in ('current_results', 'final_results'):
        _amendment_handler('am_link_inquiry_views')(out.get(group), state.get('business_quotes') or {})
    out.update(message_analysis={'intent': 'OTHER', 'observation_only': True, 'ignored_reason': reason,
                                  'target_quote_id': None, 'candidate_quote_ids': [], 'target_resolution': reason,
                                 'money_effect_blocked': True, 'primary_intent_cn': '已忽略'},
               business_rows=[], money_rows=[], message_intents=[], entity_lookup_requests=[],
               targets_reconciled=True, deals_synced=True, business_records=[], deal_results=[],
               collateral_results=[], quote_results=[], amendment_results=[], message_items=[],
               issues=([{'code': reason if rejected else 'MESSAGE_ID_CONTENT_CONFLICT', 'message_id': mid}]
                       if status == 'needs_clarification' else []))
    if withdrawn:
        state['sources'][mid]['collateral_only'] = True
        out['collateral_results'] = copy.deepcopy(state['collateral_records'])
        out['message_analysis'].pop('ignored_reason', None)
        out['message_analysis'].update(collateral_only=True, target_resolution='collateral_withdrawal',
                                       primary_intent_cn='撤回送券')
    if rejected:
        out['message_analysis']['target_warning'] = '引用或参与方身份不一致，未修改业务记录'
        out['business_records'] = list((state.get('business_quotes') or {}).values())
        warning = out['message_analysis']['target_warning']
        out['message_analysis']['fact_warning'] = warning
        project = globals().get('project_money_workflow_rows')
        if project is None:
            from huaxia.repo_parser.money_rows import project_money_workflow_rows as project
        # 只投影本轮风险。投影内部清理的空缓存不能改变拒收前态。
        out['state'] = dict(state)
        project(message, out, es_resolved={}, fast_path=True,
                prior_review_flags=[dict(source='repo-rules', code=reason, reason=warning, target_ref=mid)])
        out['state'] = state
    return _pack_money_output(out)


_CW_PURE_FACE_RE = re.compile(r'^(?:\s*\[/face/(?:\[[^\]]*\]|[^\[\]])*\]\s*)+$', re.I)
_CW_NOOP_FORBID_RE = re.compile(
    r'借|出|融|回购|隔夜|券|债|押|压|户|账户|产品|计划|专户|信托|银行|证券|基金|理财|'
    r'利率|价格|价|金额|本金|期限|天数|改|换|加|减|调|撤|取消|作废|更正|成交|done|tkn|gvn|'
    r'点|要|拿|收|给|发|拆|清|结|交割|单笔|整量|散量|起量|打折|折算|评级|AAA|AA',
    re.I,
)
_CW_WAIT_NOOP_RE = re.compile(
    r'^(?:稍等(?:[，,\s]*(?:马上|一下|片刻|一会|一会儿))?|等等|等一下|等下|等会|等会儿|马上(?:好|来)?)[~～，,。!！\s]*$'
)
_CW_CHITCHAT_NOOP_RE = re.compile(
    r'^(?:'
    r'好[的滴嘞哒]?[，,\s]*(?:我|我们)?(?:去)?(?:看|查|核实)(?:一下|下|看)?'
    r'|(?:我|我们)?(?:去)?(?:看|查|核实|确认)(?:一下|下|看)'
    r'|我?来了|在[的吗嘛]|哈+|呵+|嘻+|巧[哦啊呀呢]|留痕|咋样|怎么样|怎么说|咋说|看看我|我先蹲蹲|这还贵|哦+太贵了(?:hh)?'
    r')[~～，,。!！?？\s]*$',
    re.I,
)
_CW_QUESTION_FORBID_RE = re.compile(
    r'押|压|券|债|评级|AAA|AA|存单|打折|折算|改|换|加|减|调|撤|取消|作废|更正|'
    r'成交|done|tkn|gvn|(?<!便宜)(?<!便宜一)点|拿|收|给|另|再|拆|清算|结算|交割|单笔|起量|哪家|上家|下家|谁家',
    re.I,
)
_CW_GREET_PREFIX_RE = re.compile(
    r'^(?:(?:嗯+|恩+|好[的滴嘞]?|(?<![A-Za-z0-9])(?:ok+(?:de|la|ay|a)?|hao(?:de|d|le|da|ba|ya)?|ouke|'
    r'xing(?:de|ba)?|keyi(?:de)?|shoudao|meiwenti|enen|1{1,6})(?![A-Za-z0-9])|'
    r'老板|老师|朋友|姐|哥|那|请问|问下|问一下)(?:[,，](?!\d)|[!！~\s])+)+',
    re.I,
)
_CW_ASK_ACCOUNT_RE = re.compile(
    r'^(?:(?:这笔|本笔|那笔|这个)\s*)?(?:'
    r'(?:要)?(?:怎么|咋)\s*发'
    r'|(?:要)?发(?:给|到)?\s*(?:哪里|哪儿|哪|哪个(?:对手|对方|本方|我方)?(?:户|账户|产品户?)|谁家?)'
    r'|(?:对手|对方|本方|我方)(?:的)?(?:户|账户|产品户?)(?:是)?(?:哪个|哪家|什么)'
    r')(?:哇|呀|啊|呢|哦|哈|吧)?[?？~～!！。]*$'
)
_CW_ASK_AMOUNT_RE = re.compile(
    r'^(?:(?:这笔|本笔|那笔|这个)\s*)?(?:'
    r'(?:你|你们|贵方|贵司)?\s*(?:要|借|出|需要)?\s*(?:多少(?:万|亿|量)?|几(?:万|亿))'
    r'|(?:金额|本金|量|数量)(?:是)?多少(?:万|亿)?'
    r')(?:哇|呀|啊|呢|哦|哈|吧)?[?？~～!！。]*$'
)
_CW_ASK_RATE_RE = re.compile(
    r'^(?:(?:这笔|本笔|那笔|这个)\s*)?(?:'
    r'(?:你|你们|贵方|贵司)?\s*(?:啥|什么|多少)\s*(?:年化?利率|利率|价格|价钱|价位|报价|价)(?:了)?(?:\s*在?(?:借|出))?'
    r'|(?:年化?利率|利率|价格|价钱|价位|报价|价)\s*(?:是)?(?:多少|啥|什么)(?:了)?'
    r'|(?:能|可以)?便宜(?:点|一点)(?:吗|不|么)?'
    r'|(?:能|可以)?便宜(?:吗|不|么)'
    r'|(?:能|可以)?便宜(?=(?:哇|呀|啊|呢|哦|哈|吧)?[?？])'
    r')(?:哇|呀|啊|呢|哦|哈|吧)?[?？~～!！。]*$'
)


_CW_PRESENCE_1_LEAD_RE = re.compile(
    r'^1{1,6}(?=(?:[,，](?!\d)|[、。！!？?~～]+|[\s]+(?=[\u4e00-\u9fff])))\s*(?:(?:[,，](?!\d)|[、。！!？?~～\s])+)'
)
_CW_PRESENCE_1_TRAIL_RE = re.compile(
    r'(?:(?<!\d)[，,]+|[、。！!？?~～]+|\s+)1{1,6}\s*[!！?？。.~～]*$'
)


def _strip_money_presence_1(raw):
    """在顶层意图判定前剥离句首/句尾在位数字 1{1,6}（如 '11，稍等'、'我看下，11'、'11，怎么发？'）。"""
    s = (raw or '').strip()
    changed = False
    m = _CW_PRESENCE_1_LEAD_RE.match(s)
    if m:
        s = s[m.end():].strip()
        changed = True
    m2 = _CW_PRESENCE_1_TRAIL_RE.search(s)
    if m2 and not re.search(r'(?:借|出|收|改|到|为|成|至|利率|价格?|金额|万|亿|k|w|[+\-])\s*$', s[:m2.start()], re.I):
        s = s[:m2.start()].strip(' \t，,、。！!？?~～')
        changed = True
    return s, changed


def _money_fast_chitchat_noop(raw, message, state, active, e):
    """保守直出无业务含义的过程语与寒暄（不吞应答、不吞追问回答、不碰含业务词句）。"""
    if not raw or len(raw) > 24 or '\n' in raw:
        return False
    if any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal', 'reply_snapshot')):
        return False
    clean, had_presence_1 = _strip_money_presence_1(raw)
    if not clean:
        return False
    last = state.get('last_content') or {}
    if last.get('kind') in ('deal_intent', 'proposal'):
        if not (had_presence_1 and (_CW_WAIT_NOOP_RE.fullmatch(clean) or _CW_CHITCHAT_NOOP_RE.fullmatch(clean))):
            return False
    if last.get('kind') == 'modification':
        # 唯一目标的明确修改已落账，接着的过程语不能再确认、重做或改写它。
        previous = (state.get('amendment_messages') or {}).get(last.get('message_id')) or {}
        applied = previous.get('amendment_results') or []
        if (len(applied) != 1 or applied[0].get('processing_status') != 'applied'
                or applied[0].get('quote_id') != last.get('quote_id') or state.get('pending_question')):
            if not (had_presence_1 and (_CW_WAIT_NOOP_RE.fullmatch(clean) or _CW_CHITCHAT_NOOP_RE.fullmatch(clean))):
                return False
    if (_guard_handler('CG_NUMERIC').search(clean) or _CW_NOOP_FORBID_RE.search(clean)
            or e['_amounts'](clean) or e['_rates'](clean) or e['_source_tenors'](clean)):
        return False
    if any(name in clean for name in _guard_handler('cg_known_accounts')(state)):
        return False
    pending = state.get('pending_question') or {}
    if _CW_WAIT_NOOP_RE.fullmatch(clean):
        return pending.get('question_field') != 'acceptance'
    if pending:
        if active or pending.get('target_id') is not None or clean.startswith('好'):
            return False
    return bool(_CW_CHITCHAT_NOOP_RE.fullmatch(clean))


def _money_fast_single_question(raw, message, state, active, e):
    """纯单一要素追问直出 question 事件（不改任何业务字段；目标或槽位有歧义时交回模型）。"""
    if not raw or len(raw) > 32 or '\n' in raw or len(active) > 1:
        return None
    if any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal', 'reply_snapshot')):
        return None
    clean, _ = _strip_money_presence_1(raw)
    if not clean:
        return None
    if (_guard_handler('CG_NUMERIC').search(clean) or _CW_QUESTION_FORBID_RE.search(clean)
            or e['_amounts'](clean) or e['_rates'](clean) or e['_source_tenors'](clean)):
        return None
    if any(name in clean for name in _guard_handler('cg_known_accounts')(state)):
        return None
    topics = {m.lastgroup for m in _guard_handler('CG_FIELD').finditer(clean)}
    q = _CW_GREET_PREFIX_RE.sub('', clean).strip()
    if not q:
        return None
    target = active[0] if len(active) == 1 else None
    if topics <= {'account'} and _CW_ASK_ACCOUNT_RE.fullmatch(q):
        if target is None:
            return None
        if re.search(r'对手|对方|你方|贵方', q):
            slot = 'counterparty_account_raw' if message.get('message_direction') == 'sent' else 'our_account_raw'
        elif re.search(r'本方|我方', q):
            slot = 'our_account_raw' if message.get('message_direction') == 'sent' else 'counterparty_account_raw'
        else:
            fdir = (target.get('fields') or {}).get('funding_direction')
            slot = _guard_handler('cg_lender_slot')(fdir)
            if not slot:
                return None
        return [{'event_type': 'question', 'question_field': slot, 'target_id': target['inquiry_id']}]
    if topics <= {'rate'} and '利率债' not in raw and _CW_ASK_RATE_RE.fullmatch(q):
        ev = {'event_type': 'question', 'question_field': 'rate_pct'}
        if target is not None:
            ev['target_id'] = target['inquiry_id']
        return [ev]
    if topics <= {'amount'} and _CW_ASK_AMOUNT_RE.fullmatch(q):
        bare_how_much = not re.search(r'要|借|出|需要|万|亿|量|金额|本金|数量', q)
        q_field = 'amount_wan'
        if bare_how_much:
            if target is None:
                return None
            tf = target.get('fields') or {}
            has_amt = tf.get('amount_wan') is not None
            has_rate = tf.get('rate_pct') is not None
            if has_amt and has_rate:
                return None
            if has_amt and not has_rate:
                q_field = 'rate_pct'
            else:
                prev_mid = state.get('last_message_id')
                prev_raw = ((state.get('sources') or {}).get(prev_mid) or {}).get('raw_text') or ''
                if re.search(r'便宜|优惠|降|利率|价格|价|bp', prev_raw, re.I):
                    return None
        ev = {'event_type': 'question', 'question_field': q_field}
        if target is not None:
            ev['target_id'] = target['inquiry_id']
        return [ev]
    return None


def _money_turn_day(message, state, history, e):
    """宿主只提供物理候选。明确原单操作才选历史日，独立新报始终在当日。"""
    old = state.pop('_reference_state', None)
    old_history = state.pop('_reference_history', None) or []
    reason = state.pop('_reference_error', None)
    mid, _, issue = _amendment_handler('am_reference')(message)
    issue = issue or conversation_reference_issue(message) or reason
    if issue:
        return state, history, issue
    origin = old if old is not None else state
    if e['_money_private_conflict'](message, state, mid) or (
            old is not None and e['_money_private_conflict'](message, old, mid)):
        return state, history, 'REFERENCE_PARTICIPANT_MISMATCH'
    if old is not None and (not isinstance(old, dict) or not mid or message.get('conversation_type') == 'group'
            or not isinstance(old_history, list) or not isinstance(old.get('business_date'), str)
            or old['business_date'] >= e['_date'](message)
            or any(old.get(k) != message[k] for k in ('conversation_id', 'source_account_id'))):
        return state, history, 'REFERENCE_SCOPE_MISMATCH'
    src = (origin.get('sources') or {}).get(mid)
    linked = (origin.get('message_quote_links') or {}).get(mid) or []
    collateral = any(mid in (doc.get('source_message_ids') or []) for doc in origin.get('collateral_records') or [])
    if src:
        check = globals().get('_reference_ids')
        if check is None:
            from huaxia.repo_parser.targets import _reference_ids as check
        _, problem = check(message, origin)
        if problem:
            return state, history, problem
    elif collateral:
        # 来源离开短期窗口后，原号仍能逐表核实。券单没有逐条原文和时间，不能采信附带的快照。
        for detail in (message.get('reply_reference') or {}, message.get('reply_snapshot') or {}):
            if any(detail.get(k) for k in ('raw_text', 'text', 'source_raw_text', 'message_time')):
                return state, history, 'REFERENCE_UNRESOLVED'
            if not (detail.get('sender_id') or detail.get('message_direction')):
                continue
            for doc in origin['collateral_records']:
                if mid not in (doc.get('source_message_ids') or []):
                    continue
                role = 'request' if mid in (doc.get('request_message_ids') or []) else 'result'
                if ((detail.get('sender_id') and detail['sender_id'] != doc.get(role + '_sender_id'))
                        or (detail.get('message_direction') and detail['message_direction'] != doc.get(role + '_direction'))):
                    return state, history, 'REFERENCE_PARTICIPANT_MISMATCH'
    if mid and _SCOPE_WITHDRAWN.match(message.get('raw_text') or ''):
        if not (src or linked or collateral):
            return state, history, 'REFERENCE_NOT_FOUND'
        if collateral:
            if src and any(src.get(k) != message.get(k) for k in ('sender_id', 'message_direction')):
                return state, history, 'REFERENCE_PARTICIPANT_MISMATCH'
            if message.get('target_quote_id') or message.get('target_ordinal') is not None or mid == message['message_id']:
                return state, history, 'REFERENCE_TARGET_CONFLICT'
            if old is not None:
                return e['load_state'](old, dict(message, reply_to_message_id=mid)), old_history, ''
    if old is None:
        return state, history, ''
    if not (src or linked or collateral):
        return state, history, 'REFERENCE_NOT_FOUND'
    named, ordinal = message.get('target_quote_id'), message.get('target_ordinal')
    if named is not None or ordinal is not None:
        # 独立新报只能放弃已核实的历史背景，不能替无效引用或冲突档位兜底。
        order = (src or {}).get('offer_quote_order') or linked
        if (named is not None and (not isinstance(named, str) or named not in linked)
                or ordinal is not None and (type(ordinal) is not int or not 1 <= ordinal <= len(order)
                    or order[ordinal - 1] not in linked or named is not None and order[ordinal - 1] != named)):
            return state, history, 'REFERENCE_TARGET_CONFLICT'
    raw = message.get('raw_text') or ''
    intent = _amendment_handler('am_intent')(message)
    if re.search(r'(?:撤销|作废|取消)\s*成交|成交\s*(?:撤销|作废|取消)', raw):
        linked_deals = [d for d in old.get('deals') or [] if mid in (
            d.get('source_message_id'), d.get('updated_message_id'), d.get('confirm_message_id'))]
        if len(linked_deals) != 1 or linked_deals[0].get('status') != 'confirmed':
            return state, history, 'REFERENCE_TARGET_CONFLICT'
    tenors = e['_source_tenors'](raw)
    old_terms = {((old.get('business_quotes') or {}).get(k, {}).get('fields') or {}).get('tenor') for k in linked}
    if not old_terms and src:
        old_terms = e['_source_tenors'](src.get('raw_text', ''))
    new_tenor = len(tenors) == 1 and not tenors.intersection(old_terms)
    independent = intent == 'NEW_INQUIRY' or (intent != 'MODIFY' and new_tenor
                  and not re.search(r'撤|取消|作废|成交|验券|送券|清单|换券|对券|兑券', raw))
    # 只有一份日期桶可提交。先在原引用范围内识别券单动作，再决定能否独立新报；
    # 即使没有借出动词，独立期限行也不能带着旧结果改写今日同券。
    if collateral and (independent or tenors and re.search(r'[\n；;。]', raw)):
        if (re.search(r'通过|不收|没过|过了|可押|不可押|合格|打折|折扣|折算|[送验对兑补换撤]券|清单', raw)
                or _context_collateral_candidate(message, origin)):
            return state, history, 'REFERENCE_MULTI_DAY_ACTION'
    if independent:
        for key in ('reply_reference', 'reply_to_message_id', 'reply_snapshot', 'target_quote_id', 'target_ordinal'):
            message.pop(key, None)
        message['historical_reference_id'] = mid
        return state, history, ''
    if collateral or re.search(r'[对验兑送补换]券|撤|取消|作废|改|更正|调整|补户|清算', raw) or intent == 'MODIFY':
        return e['load_state'](old, message), old_history, ''
    return state, history, 'REFERENCE_UNRESOLVED'


def _unpack_master_data_field(master_data_json):
    if isinstance(master_data_json, str) and '_hx_archive_v1' in master_data_json:
        try:
            return loads_workflow_field(master_data_json, 'master_data')
        except ValueError:
            return loads_workflow_field(master_data_json, 'master')
    return master_data_json


def prepare_context(message_json, state_json='{}', history_json='[]', images_present=False, master_data_json='[]'):
    e = _engine()
    # Dify 的可选输入可能以空值传入。统一成默认空列表，非空畸形 JSON 仍交主数据校验。
    if master_data_json is None or master_data_json == '':
        master_data_json = '[]'
    else:
        master_data_json = _unpack_master_data_field(master_data_json)
    message = (
        loads_workflow_field(message_json, 'message')
        if isinstance(message_json, str)
        else copy.deepcopy(loads_workflow_field(message_json, 'message'))
    )
    e['validate_message'](message)
    state = e['load_state'](state_json, message)
    if isinstance(history_json, str):
        history = loads_workflow_field(history_json or '[]', 'history')
    elif history_json is None:
        history = []
    elif isinstance(history_json, list):
        history = list(history_json)
    else:
        history = history_json
    if not isinstance(history, list):
        raise ValueError('HISTORY_ARRAY_REQUIRED')
    message.pop('historical_reference_id', None)
    state, history, reference_error = _money_turn_day(message, state, history, e)
    security_base_state = copy.deepcopy(state)
    # 仅扫描外部不可信输入（当前消息与增量历史）；历史已入库 state 已在先前轮次逐轮校验，避免长会话触达节点上限
    security = _context_security_scan({'message': message, 'history': history})
    if security['verdict'] == 'block':
        output = _security_context_output(message, state, security)
        return dict(output, fast='yes', image_mode='no', message_json='{}',
                    security_base_state_json=output['state_json'], history_json='[]', master_data_json='[]')
    if reference_error:
        result = _money_ignored(dict(message, raw_text='', source_raw_text=message['raw_text']), state, reference_error)
        return dict(result, fast='yes', image_mode='no', security_base_state_json=result['state_json'],
                    message_json='{}', history_json='[]', master_data_json='[]')
    history = [old for old in history if not isinstance(old, dict) or not (
        old.get('status') in ('needs_review', 'needs_clarification', 'security_blocked')
        or old.get('processing_status') in ('needs_clarification', 'security_blocked'))]
    for old in history:
        e['validate_message'](old)
        if old['conversation_id'] != message['conversation_id'] or old['source_account_id'] != message['source_account_id']:
            raise ValueError('CROSS_CONVERSATION_HISTORY')
        if e['_privacy_filtered'](old) or e['_money_private_conflict'](old, state):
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
                prev, ignored = message_scope(old, 'money')
                if ignored:
                    _money_ignored_source(e, state, prev, ignored)
                else:
                    # 历史仅可补证据。对手账号须由当前合法消息单独确定。
                    e['_record_source'](state, prev, bind_peer=False)
    history = scope_history(history, 'money')
    # 接收器和工作流调用方使用两种视觉开关名。任何显式关闭都优先于附件存在。
    disabled = message.get('llm_enabled') is False or any(
        str(message.get(key) or '').strip().lower() == 'off' for key in ('vision', 'vision_mode'))
    can_transcribe = images_present and not disabled
    scoped, reason = message_scope(message, 'money', images_present=can_transcribe)
    if not reason and disabled and scoped.get('content_type') == 'image':
        reason = 'IMAGE_SKIPPED'
    if reason:
        ref = _amendment_handler('am_reference')(message)[0] if reason == 'WITHDRAWN_COPY' else None
        result = _money_ignored(scoped, state, reason, withdrawal_ref=ref)
        return dict(result, fast='yes', image_mode='no', security_base_state_json=result['state_json'],
                    message_json='{}', history_json='[]', master_data_json='[]')
    message = scope_reply(scoped, 'money')
    plan = _money_plan(message, state, e)
    if plan:
        fast = _money_run_units(message, state, plan, e, master_data_json)
        if fast is not None and (
            fast.get('processing_status') == 'needs_clarification'
            or (fast.get('message_analysis') or {}).get('money_effect_blocked')
        ):
            fast_issues = [
                iss for iss in (fast.get('issues') or [])
                if isinstance(iss, dict) and iss.get('code')
            ]
            if not fast_issues:
                fast_issues = [
                    {'code': flg.get('code')}
                    for flg in (fast.get('review_flags') or [])
                    if isinstance(flg, dict) and flg.get('code')
                ]
            fast = _money_atomic_rollback(message, state, e, master_data_json, fast_issues, plan)
    else:
        fast, message = _money_rule_turn(message, state, e, security_base_state, master_data_json, images_present)
    kind = message.get('content_type', 'text')
    has_pic_tag = bool(re.search(r'\[/pic/[^\]]+\]', message['raw_text'], re.I))
    if fast:
        return _pack_money_output(
            fast,
            extra={
                'fast': 'yes',
                'image_mode': 'yes' if can_transcribe and (kind in ('image', 'mixed') or has_pic_tag) else 'no',
                'security_base_state_json': '',
                'message_json': pack_workflow_field(message, 'message'),
                'history_json': '',
                'master_data_json': master_data_json if (isinstance(master_data_json, str) and len(master_data_json) <= 74999) else '',
            },
        )
    return {
        'fast': 'no',
        'image_mode': 'yes' if can_transcribe and (kind in ('image', 'mixed') or has_pic_tag) else 'no',
        'security_base_state_json': _compact_money_state(
            copy.deepcopy(security_base_state),
            current_mid=security_base_state.get('last_message_id'),
            max_chars=70000, preserve_input=True,
        ),
        'result_json': '{}',
        'state_json': _compact_money_state(state, current_mid=message.get('message_id'), max_chars=70000),
        'processing_status': '',
        'message_json': pack_workflow_field(message, 'message'),
        'history_json': _safe_money_passthrough_field(history[-16:] if isinstance(history, list) else history, 'history', '[]'),
        'master_data_json': _safe_money_passthrough_field(master_data_json, 'master', '[]'),
        'collateral_results_json': '[]',
        'quote_results_json': '[]',
        'business_records_json': '[]',
        'amendment_results_json': '[]',
        'message_analysis_json': '{}',
        'deal_results_json': '[]',
        'entity_lookup_requests_json': '[]',
    }


def _safe_money_passthrough_field(value, kind, fallback='[]'):
    """Dify 慢路下游节点已直连 start.history_json / start.master_data_json，pre 节点透传副本超 75KB 时安全降级，避免阻断。"""
    try:
        return pack_workflow_field(value, kind)
    except ValueError:
        return fallback


def _money_rule_turn(message, state, e, security_base_state, master_data_json, images_present, *, receipt_base=None):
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
    elif text_fast and _CW_PURE_FACE_RE.fullmatch(raw):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif (text_fast and len(active) == 1
          and not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal'))
          and re.fullmatch(
              r'\s*(?:再来|再要|另来)\s*' + e['NUM'] + r'\s*(?:kw|k|w|e|亿元|万元|亿|万)\s*(?:可以不|可以吗|行吗|吧)?[?？!！。~～]?\s*',
              raw, re.I)
          and len(e['_amounts'](raw)) == 1
          and (message.get('conversation_type') != 'group' or active[0].get('counterparty_sender_id') == message['sender_id'])):
        fast = e['apply_events'](message, state, [{'event_type': 'open', 'fields': {}}])
    elif text_fast and _guard_handler('cg_third_party_ask')(raw):
        # "上家是哪家" / "你家2.93e等哪家~": a question about a third party carries no action -> no model call, no change (cf. G8).
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and re.fullmatch(
            r'(?:(?:这笔|那笔|这个|我方|我们|我)[，,\s]*)?(?:先|暂时|暂|还是)?'
            r'(?:不(?:要|拿|收|借|出|做|接|成交)|拿不了|接不了|做不了|不行|没法做)(?:了|啦|哈|吧)?[~～，,。!！\s]*', raw):
        # 拒绝当前提议不等于撤销已建单据。该句打断提议，后续应答不得跨过否定句成交。
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and active and re.fullmatch('[\\w（）()\\- \\t]*?(?:等待|等(?!于|级|额|份))[ \\t]*[\\w（）()\\-]+[。！!~～]?', raw) and (not re.search('改|换|加|减|发|借|出|利率|金额|利息|期限|^\\s*\\d', raw)) and (not e['_source_tenors'](raw)) and (not e['_amounts'](raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and active and re.fullmatch('(?:(?:刚才|刚刚|之前|已经)?(?:说|他说|对方说)?(?:已经|已)?还[钱款]了?|(?:我|我们)?(?:去)?(?:看|查|核实|确认)(?:一下|下))[。！!~～]?', raw):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif (text_fast and not e['_source_tenors'](raw) and not e['_rates'](raw)
          and (e['_collateral_label'](re.sub('^(?:我|我们)?(?:押|压)?', '', raw).replace(' ', ''))
               or _guard_handler('cg_asset_class_only')(raw))):
        fast = e['apply_events'](message, state, [{'event_type': 'collateral'}])
    elif text_fast and len(active) == 1 and (len(e['_amounts'](raw)) == 1) and re.fullmatch(
            r'(?:(?:只剩|改为|改成|减到|减至|合计|总计)\s*\d+(?:\.\d+)?\s*(?:kw|k|w|e|亿元|万元|亿|万)'
            r'|\d+(?:\.\d+)?\s*(?:kw|k|w|e|亿元|万元|亿|万)\s*(?:合计|总计))[。！!~～]?',
            raw, re.I) and (not raw.startswith('只剩') or message['message_direction'] == 'received'):
        fast = e['apply_events'](message, state, [{'event_type': 'update', 'target_id': active[0]['inquiry_id'], 'fields': {'amount_wan': e['_amounts'](raw)[0]}}])
    elif text_fast and standalone_terms and (len(active) <= 1) and e['_amounts'](standalone_terms[1]):
        values = e['_amounts'](standalone_terms[1])
        fields = {'amount_wan': values[0], 'tenor': e['_tenor'](standalone_terms[2])}
        event = {'event_type': 'update' if active else 'open', 'fields': fields}
        if active:
            event['target_id'] = active[0]['inquiry_id']
        fast = e['apply_events'](message, state, [event])
    elif (text_fast and direction_question and (len(active) <= 1)
          and (not direction_question[1] or e['_amounts'](direction_question[2]))):
        fields = {'funding_direction': e['_direction_from_source'](message, 'sender')}
        if direction_question[1]:
            dq_values = e['_amounts'](direction_question[2])
            fields.update(tenor=e['_tenor'](direction_question[1]), amount_wan=dq_values[0])
        event = {'event_type': 'update' if active else 'open', 'fields': fields}
        if active:
            event['target_id'] = active[0]['inquiry_id']
        fast = e['apply_events'](message, state, [event, {'event_type': 'question', 'question_field': 'acceptance'}])
    elif text_fast and re.fullmatch('(?:隔夜|O/N|ON|\\d+\\s*[dDmM天日])?\\s*(?:还有(?:吗|不)?|还出(?:吗|不)?|有吗|有不)[?？~～]?', raw, re.I):
        fast = e['apply_events'](message, state, [{'event_type': 'question', 'question_field': 'unknown'}])
    elif text_fast and re.search('拆\\s*[一二三四五六七八九两0-9]+\\s*笔', raw) and (not e['_amounts'](raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'question', 'question_field': 'unknown'}])
    elif text_fast and re.fullmatch(r'1{1,6}\s*[?？!！~～。.]*', raw):
        # 单独的 1 / 11 / 111（含问号与标点）顶层意图拦截，绝不进入金额/利率槽位，即使当前 pending_question 为 amount_wan
        fast = e['apply_events'](message, state, [{'event_type': 'ack'}])
    elif text_fast and re.fullmatch('\\d+[?？]?', raw) and (not ((state.get('pending_question') or {}).get('question_field') == 'amount_wan' and (state.get('pending_question') or {}).get('target_id'))):
        fast = e['apply_events'](message, state, [{'event_type': 'ack'}])
    elif text_fast and (_guard_handler('cg_is_ack')(raw) or _guard_handler('cg_is_invitation')(raw)
                        or re.fullmatch('(?:早早?|谢谢|稍等)(?:[，,\\s~～!！。]*)', raw, re.I)):
        # 应答语通用口径: an acknowledgement never reaches the model; its meaning comes from the most recent content (am_finalize).
        fast = e['apply_events'](message, state, [{'event_type': 'ack'}])
    elif (text_fast and len(raw) <= 36 and re.search('谢谢|感谢|辛苦|多谢', raw)
          and not re.sub(r'谢谢|感谢|辛苦|多谢|麻烦|老板|老师|经理|您好|你好|你|您|早上|上午|下午|晚上|'
                         r'好(?:的)?|了|啦|哈|呀|啊|哒|嗯|嘞|滴|呢|哦|噢|[,，.!！。~～\s]', '', raw)):
        # 单纯致谢没有机构、账户或交易员依据。带有明确交易动作的句子仍走原流程。
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and (not state['inquiries']) and (not state['quotes']) and (not re.search('借|出|回购|隔夜|券|\\d|账户|户|利率|金额|价格|资金|整量|散量|早还|宽松', raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and _money_fast_chitchat_noop(raw, message, state, active, e):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    if fast is None and text_fast:
        q_events = _money_fast_single_question(raw, message, state, active, e)
        if q_events is not None:
            fast = e['apply_events'](message, state, q_events)
    if fast is None and text_fast:
        try:
            events = _context_market_events(message, e, state)
            if events is None and detail and not detail.get('mixed') and _context_collateral_only(detail):
                events = [{'event_type': 'collateral'}]
            if events is None:
                handler = globals().get('context_fast_events')
                if handler is None:
                    from huaxia.context_fast_rules import context_fast_events as handler
                events = handler(message, state, e, receipt_base=receipt_base)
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
        if not (fast.get('message_analysis') or {}).get('observation_only') and (
                not fast.get('independent_market') or (detail or {}).get('mixed')):
            fast = _attach_collateral(fast, message, candidate=detail, images_missing=missing)
        _funding_handler('fb_annotate_quotes')(fast, message, state, e)
        fast = _amendment_handler('am_finalize')(fast, message)
        fast = _finalize_money_workflow_result(fast, message, security_base_state, master_data_json)
    return fast, message


def _money_plan(message, state, e):
    plan = conversation_plan(message, 'money')
    mid = message['message_id']
    if (message.get('conversation_type') == 'group' or message.get('source_text_complete') is False
            or e['_privacy_filtered'](message) or e['_date'](message) != state.get('business_date')
            or message.get('content_type', 'text') != 'text' and message.get('ocr_status') != 'ok'
            or mid in state.get('seen_message_ids', ()) or mid in state.get('message_quote_links', {})
            or mid in state.get('collateral_seen_ids', ())
            or any(q.get('source_message_id') == mid for q in state.get('quotes') or ())
            or state.get('last_message_time') and e['_instant'](message) < e['_instant'](
                {'message_time': state['last_message_time']})):
        return []
    if (not 2 <= len(plan) <= 40 or conversation_reference_issue(message)
            or e['_money_private_conflict'](message, state, message.get('reply_to_message_id'))):
        return []
    if ({u['action'] for u in plan} <= {'amend', 'hold', 'cancel'}
            and _amendment_handler('am_instruction_issue')(message, state, e)):
        return []
    ref = _amendment_handler('am_reference')(message)[0]
    if ref and any(u['action'] == 'collateral' for u in plan) and any(
            ref in (c.get('source_message_ids') or []) for c in state.get('collateral_records') or []):
        for unit in plan:
            unit['uses_reference'] = unit['action'] == 'collateral'
    return plan


def _money_unit_master(master, raw, unit):
    """主数据命中仍基于原文区间，只向当前句投递完整落在该区间内的证据。"""
    try:
        value = json.loads(master) if isinstance(master, str) else master
    except (ValueError, TypeError):
        return master
    if not isinstance(value, dict) or not isinstance(value.get('fuzzy_matches'), list):
        return master
    offset = unit['start'] - (len(raw) - len(raw.lstrip()))
    hits = []
    for hit in value['fuzzy_matches']:
        if not isinstance(hit, dict):
            continue
        a, b = hit.get('start'), hit.get('end')
        if type(a) is int and type(b) is int and offset <= a < b <= offset + len(unit['text']):
            hits.append(dict(hit, start=a-offset, end=b-offset))
    return dict(value, fuzzy_matches=hits)


def _money_unit_evidence(parsed, units, e, *, ungrounded=None):
    """模型只请求一次。按当句独有的要素分发提议，不依据数组位置猜测所属句。"""
    answers = [{'events': [], 'collateral_items': []} for _ in units]
    if not isinstance(parsed, dict) or not isinstance(parsed.get('events'), list) or len(parsed['events']) > 40:
        return answers
    cues = [(e['_amounts'](u['text']), e['_rates'](u['text']), e['_source_tenors'](u['text'])) for u in units]
    all_cues = [set().union(*(c[pos] for c in cues)) for pos in range(3)]
    full_text = '\n'.join(u['text'] for u in units)
    has_shorthand_rate = bool(re.search(r'(?:^|\s)\d{2}\s*(?:给你|给吧|给|就按)', full_text))
    roles = {'open': ('inquiry', 'take', 'quote'), 'quote': ('quote', 'inquiry'),
             'update': ('take', 'amend', 'inquiry', 'quote', 'ticket'), 'cancel': ('cancel',),
             'collateral': ('collateral',), 'ack': ('ack',), 'question': ('inquiry', 'quote', 'take'),
             'noop': ('other',)}
    for event in parsed['events']:
        if (not isinstance(event, dict) or not isinstance(event.get('event_type'), str)
                or not isinstance(event.get('fields') or {}, dict)
                or not isinstance(event.get('field_sources') or {}, dict)):
            continue
        actions = roles.get(event['event_type'], ())
        choices = {i for i, unit in enumerate(units) if unit['action'] in actions}
        event_ungrounded = []
        delta_val = event.get('amount_delta_wan')
        has_delta = delta_val is not None
        if has_delta:
            try:
                delta_abs = abs(float(delta_val))
            except (TypeError, ValueError):
                delta_abs = None
            if delta_abs is None or delta_abs not in all_cues[0]:
                event_ungrounded.append('NUMBER_NOT_IN_SOURCE')
        for key, value in (event.get('fields') or {}).items():
            if value is None:
                continue
            if key in ('amount_wan', 'rate_pct', 'tenor'):
                pos = ('amount_wan', 'rate_pct', 'tenor').index(key)
                check_val = value
                if key == 'tenor' and isinstance(value, str):
                    try:
                        check_val = e['_tenor'](value)
                    except Exception:  # noqa: BLE001
                        check_val = value
                if not (type(check_val) in (str, int, float) and check_val in all_cues[pos]):
                    if key == 'amount_wan' and not has_delta:
                        event_ungrounded.append('NUMBER_NOT_IN_SOURCE')
                    elif key == 'rate_pct' and not has_shorthand_rate:
                        event_ungrounded.append('NUMBER_NOT_IN_SOURCE')
                    elif key == 'tenor':
                        event_ungrounded.append('TENOR_NOT_IN_SOURCE')
                choices = {i for i in choices if type(check_val) in (str, int, float) and check_val in cues[i][pos]}
            elif key.endswith('_raw') and isinstance(value, str) and value:
                choices = {i for i in choices if value in units[i]['text']}
        if len(choices) == 1:
            events = answers[choices.pop()]['events']
            if event not in events:
                events.append(event)
        elif not choices and event_ungrounded and ungrounded is not None:
            ungrounded.extend(event_ungrounded)
    candidates = [i for i, unit in enumerate(units) if unit['action'] == 'collateral']
    if len(candidates) == 1 and isinstance(parsed.get('collateral_items'), list):
        answers[candidates[0]]['collateral_items'] = parsed['collateral_items']
    return answers


def _money_unit_sources(parsed, mid, sub):
    def rebind(value):
        if isinstance(value, list):
            return [rebind(item) for item in value]
        if isinstance(value, dict):
            return {k: rebind(v) for k, v in value.items()}
        return sub if value == mid else value
    events = []
    for event in parsed['events']:
        patch = {k: rebind(event[k]) for k in ('source_message_ids', 'field_sources') if k in event}
        events.append(dict(event, **patch))
    return dict(parsed, events=events)


def _money_merged_rows(merged, records):
    """一次提交只投影同一业务对象的末版，整张券单逐行保留。"""
    wide, business = {}, {}
    for n, (_, _, result) in enumerate(records):
        rows, links = result.get('money_rows') or [], result.get('money_row_links') or []
        if len(rows) != len(links):
            raise RuntimeError('MONEY_ROW_LINKS_MISMATCH')
        grouped = {}
        quote_ids = []
        for j, (row, link) in enumerate(zip(rows, links)):
            key = next(((k, link[k]) for k in ('collateral_id', 'deal_id', 'inquiry_id', 'quote_id')
                        if link.get(k)), (n, j))
            if key[0] == 'collateral_id':
                key += (row.get('intent'),)
            if key[0] == 'quote_id':
                quote_ids.append(key)
            grouped.setdefault(key, []).append((row, link))
        wide.update(grouped)
        # 业务简表的行情行不带主键，按本句的原始 quote_results 顺序与宽表行情链接对齐。
        quotes = iter(quote_ids)
        for j, row in enumerate(result.get('business_rows') or []):
            key = next(((k, row[k]) for k in ('deal_id', 'inquiry_id', 'quote_id') if row.get(k)), (n, j))
            if row.get('intent_category') == '行情':
                key = next(quotes, key)
            business[key] = row
    merged['business_rows'] = list(business.values())
    merged['money_rows'] = [row for group in wide.values() for row, _ in group]
    merged['money_row_links'] = [link for group in wide.values() for _, link in group]
    validate_money_deal_changes(merged, merged['state'], merged['message_id'])
    return merged


def _money_run_units(message, state, plan, e, master, post=None):
    """逐句执行本域规则。需要模型时保留未提交前态，后置只重放一次。"""
    records, current = [], state
    def receipt(unit):
        return unit.get('boundary_source') == 'document' and unit['action'] == 'ticket'
    receipt_base = None
    for n, unit in enumerate(plan, 1):
        part = conversation_part(message, unit, n)
        if not receipt(unit):
            receipt_base = None
        elif (receipt_base is None and n < len(plan) and receipt(plan[n])
              and not any(message.get(k) is not None for k in (
                  'reply_to_message_id', 'reply_reference', 'reply_snapshot', 'target_quote_id', 'target_ordinal'))):
            receipt_base = current['inquiries']
        if message.get('ocr_status') == 'ok':
            part['content_type'] = 'text'
        if not unit.get('uses_reference'):
            for k in ('reference_source_account_id', 'reference_conversation_id', 'reference_counterparty_id',
                      'withdrawn_message_id', 'target_record_id', 'collateral_record_id', 'list_revision'):
                part.pop(k, None)
        local = _money_unit_master(master, message['raw_text'], unit)
        if unit['action'] == 'hold':
            result = _funding_handler('fb_fact')(part, current, e, 'UNCHANGED_TERMS')
            result = _amendment_handler('am_finalize')(result, part)
            result = _finalize_money_workflow_result(result, part, current, local)
        else:
            result, effective = _money_rule_turn(
                part, copy.deepcopy(current), e, current, local, False, receipt_base=receipt_base)
            if result is None:
                if post is None:
                    return None
                result = post(n, effective, current, local)
        records.append((unit, part, result))
        current = result['state']
    merged = conversation_finish_units(message, state, records, 'money')
    # 后句没有引用时，也要按完整消息校验重投。档位顺序包含本轮各段行情。
    saved = merged['state']
    mid = message['message_id']
    metadata = saved['sources'][mid]
    e['_record_source'](saved, message)
    saved['sources'][mid] = {**metadata, **saved['sources'][mid]}
    order = [q['quote_id'] for q in saved['quotes'] if q.get('source_message_id') == mid]
    if order:
        saved['sources'][mid]['offer_quote_order'] = order
    # 最后一段无法代表整条的实体顺序和放行条件，合并后按末版重新生成下标和查找请求。
    merged = _match_standard_names(merged, master, message)
    merged['entity_lookup_requests'] = _build_money_entity_lookup_requests(merged, message)
    return _money_merged_rows(merged, records)


def _money_atomic_rollback(message, base_state, e, master, issues, plan):
    """P0-8 整条原子回滚：保持前态所有业务与验券账本不变，仅推进版本与已见消息号。"""
    mid = message['message_id']
    rolled = copy.deepcopy(base_state)
    e['_record_source'](rolled, message)
    rolled['version'] = int(base_state.get('version') or 0) + 1
    rolled['last_message_id'] = mid
    if not rolled.get('last_message_time') or e['_instant'](message) >= e['_instant']({'message_time': rolled['last_message_time']}):
        rolled['last_message_time'] = message['message_time']
    seen = list(rolled.get('seen_message_ids') or [])
    if mid not in seen:
        seen.append(mid)
    rolled['seen_message_ids'] = seen[-200:]
    norm_issues = []
    for item in issues or []:
        code = item.get('code') if isinstance(item, dict) else str(item)
        if not code:
            continue
        entry = {'message_id': mid, 'code': code}
        if entry not in norm_issues:
            norm_issues.append(entry)
    if not norm_issues:
        norm_issues = [{'message_id': mid, 'code': 'MONEY_UNIT_UNRESOLVED'}]
    st_issues = list(rolled.get('issues') or [])
    for entry in norm_issues:
        if entry not in st_issues:
            st_issues.append(entry)
    rolled['issues'] = st_issues[-20:]
    out = e['_state_output'](rolled, [], message, 'needs_clarification')
    out['version'] = rolled['version']
    out['final_results'] = []
    out['quote_results'] = []
    out['deal_results'] = []
    out['amendment_results'] = []
    out['collateral_results'] = copy.deepcopy(base_state.get('collateral_records') or [])
    out['business_records'] = copy.deepcopy(list((rolled.get('business_quotes') or {}).values()))
    out['message_items'] = []
    out['message_intents'] = []
    out['issues'] = norm_issues
    out['targets_reconciled'] = True
    out['deals_synced'] = True
    primary_code = norm_issues[0]['code']
    warning = '模型输出含未接地要素或分句冲突，整条消息已原子回滚，请人工核对'
    segments = [
        dict(segment_id=idx, start=u['start'], end=u['end'], action=u['action'],
             boundary_source=u.get('boundary_source', 'rules'), intent=u['action'],
             target_ids=[], status='review')
        for idx, u in enumerate(plan, 1)
    ]
    out['message_analysis'] = {
        'intent': 'OTHER',
        'observation_only': True,
        'money_effect_blocked': True,
        'target_quote_id': None,
        'candidate_quote_ids': [],
        'target_resolution': primary_code,
        'fact_warning': warning,
        'target_warning': warning,
        'context_delta': {
            'objects': [],
            'segments': segments,
            'focus': rolled.get('conversation_focus') or {},
        },
    }
    out['review_flags'] = [{
        'source': 'repo-rules',
        'code': primary_code,
        'reason': warning,
        'target_ref': mid,
    }]
    out['business_rows'] = []
    out['money_rows'] = []
    out['money_row_links'] = []
    out = _match_standard_names(out, master, message)
    out['entity_lookup_requests'] = []
    validate_money_deal_changes(out, out['state'], mid)
    return out


def _money_post_units(message, state, plan, e, master, parsed, refs, repeated):
    ungrounded = []
    answers = _money_unit_evidence(parsed, plan, e, ungrounded=ungrounded)
    if ungrounded:
        return _money_atomic_rollback(message, state, e, master, ungrounded, plan)

    rollback_issues = []

    def resolve(n, part, current, local):
        choice = answers[n-1]
        code = 'MONEY_UNIT_UNRESOLVED'
        try:
            if refs is not None:
                choice = _money_restore_events(choice, refs)
            choice = _money_unit_sources(choice, message['message_id'], part['message_id'])
            choice = _money_current_events(choice, part, current)
        except (TypeError, ValueError, AttributeError):
            code, choice = 'SOURCE_ID_INVALID', None
        if choice and (choice['events'] or choice['collateral_items']):
            res = _money_post_turn(choice, part, copy.deepcopy(current), current, local, e, repeated)
            if res.get('processing_status') == 'needs_clarification' or (res.get('message_analysis') or {}).get('money_effect_blocked'):
                rollback_issues.extend(res.get('issues') or [{'code': 'MONEY_UNIT_UNRESOLVED'}])
            return res
        rollback_issues.append({'code': code})
        result = _funding_handler('fb_fact')(
            part, current, e, code, warning='本句未能确定完整要素或唯一目标，请核对')
        result = _amendment_handler('am_finalize')(result, part)
        return _finalize_money_workflow_result(result, part, current, local, fast_path=False)

    merged = _money_run_units(message, state, plan, e, master, resolve)
    if (rollback_issues
            or merged.get('processing_status') == 'needs_clarification'
            or (merged.get('message_analysis') or {}).get('money_effect_blocked')):
        issues = rollback_issues or [
            iss for iss in (merged.get('issues') or [])
            if isinstance(iss, dict) and iss.get('code')
        ]
        return _money_atomic_rollback(message, state, e, master, issues, plan)
    return merged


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


def _money_current_events(parsed, message, state):
    """历史只为本轮补证。纯引用旧消息的模型事件不能在本轮重复建单、写价或改状态。"""
    if not isinstance(parsed, dict) or not isinstance(parsed.get('events'), list):
        return parsed
    current = message['message_id']
    ref = message.get('reply_reference')
    reply = message.get('reply_to_message_id') or (ref.get('message_id') if isinstance(ref, dict) else None)
    target = message.get('target_quote_id')
    # 指定了报价时以该档为准。同一原消息上的其他档不能扩大可修改目标。
    allowed = {target} if target else ({reply} if reply else set())
    cited_quotes = []
    if allowed:
        linked = (state.get('message_quote_links') or {}).get(reply) or []
        for key, record in (state.get('business_quotes') or {}).items():
            entity = record.get('entity_id')
            if (target and target in (key, entity)) or (not target and (
                    key in linked or reply in (record.get('message_ids') or []))):
                allowed.update(v for v in (key, entity) if v)
                if target and reply and reply in (record.get('message_ids') or []):
                    allowed.add(reply)
        for quote in state.get('quotes') or []:
            keys = {v for v in (quote.get('quote_id'), quote.get('business_quote_id')) if v}
            source = quote.get('source_message_id')
            if (keys & allowed) or (not target and reply and reply == source):
                allowed.update(keys)
                if source:
                    allowed.add(source)
                    if ((not reply or source == reply or keys.intersection(linked))
                            and quote.get('status') not in ('cancelled', 'withdrawn')
                            and not quote.get('superseded_by_quote_id') and quote.get('source_text_complete') is not False):
                        cited_quotes.append(keys | {source})
    targets, active = set(), set()
    if target:
        for item in state.get('inquiries') or []:
            iid = item.get('inquiry_id')
            if not iid or item.get('status') == 'cancelled':
                continue
            active.add(iid)
            links = {iid, item.get('business_quote_id')}
            if not item.get('inherited_price_invalid') and 'QUOTE_CONDITIONS_UNMET' not in (item.get('issues') or []):
                proof = (item.get('field_sources') or {}).get('rate_pct') or {}
                links.add(item.get('source_quote_id') or proof.get('quote_id'))
            if links & allowed:
                targets.add(iid)
    raw = _guard_handler('cg_strip_broker')(message.get('raw_text') or '')
    engine = _engine()
    closed_quotes = engine['_interrupted_quote_refs'](state, message)
    has_amount = bool(engine['_amounts'](raw))
    has_rate = bool(engine['_rates'](raw))
    keep = []
    for event in parsed['events']:
        if not isinstance(event, dict):
            keep.append(event)
            continue
        if event.get('event_type') == 'question':
            # 只有本轮确实在问要素时才建立待答状态，历史追问不能重新占用本轮焦点。
            if _volume_change_notice(raw):
                continue
            if (not state.get('inquiries') and not reply and not target
                    and not _guard_handler('CG_FIELD').search(raw)
                    and not _guard_handler('CG_NUMERIC').search(raw) and not engine['_source_tenors'](raw)):
                continue
            if not (any(_guard_handler(k).search(raw) for k in (
                    'CG_ACCOUNT_QUESTION', 'CG_INSTRUCTION_QUESTION', 'CG_QUESTION', 'CG_FIELD'))
                    or re.search(r'询问|问下|请问|请教|麻烦报|报一下|报个|谁|几[天笔个家]|有无|有没|有没有|可不|能不能|是不是|对不对|行不|呢|[么嘛][。！!~～\s]*$', raw)):
                continue
            topics = {m.lastgroup for m in _guard_handler('CG_FIELD').finditer(raw)}
            # 进度追问不能凭在谈询价补出报户请求。加减量的过程通知也没有金额待答项。
            if (event.get('question_field') in ('our_account_raw', 'counterparty_account_raw')
                    and re.search(r'进度|进展|结果|消息|如何|怎么|咋样|反馈|出来|顺利|搞定', raw)
                    and 'account' not in topics and not re.search(r'户|产品|机构|哪家|哪个|谁|发给|发到|收款|付款|用什么|走什么', raw)):
                continue
            if (event.get('question_field') == 'amount_wan' and _guard_handler('cg_no_numeric_volume_change')(message)
                    and not any(_guard_handler(k).search(raw) for k in ('CG_ACCOUNT_QUESTION', 'CG_INSTRUCTION_QUESTION', 'CG_QUESTION'))
                    and not re.search(r'多少|几|有无|能否|问|报量|呢', raw)):
                continue
            if (topics == {'rate'} and _guard_handler('CG_ACCOUNT_QUESTION').search(raw)
                    and not re.search(r'利率债|押|券|结算|清算|交易员|户名|评级', raw)):
                event = dict(event, question_field='rate_pct')
        # 在来源列表加上本轮编号并不能证明之前的价量是新行情。
        fields = event.get('fields') or {}
        # 先剔除误填进产品栏的押品类别，再按报价要素和证据判重。真实产品和其他有效档位仍独立处理。
        if event.get('event_type') == 'quote':
            classes = {key for key in ('our_account_raw', 'counterparty_account_raw')
                       if _guard_handler('cg_asset_class_only')(fields.get(key))}
            if classes:
                fields = {k: v for k, v in fields.items() if k not in classes}
                event = dict(event, fields=fields, field_sources={
                    k: v for k, v in (event.get('field_sources') or {}).items() if k not in classes})
        # 对手身份来自会话或明确的机构角色，不能把押品、报价条件中的片段写成对方机构。
        institution = fields.get('counterparty_institution_raw')
        if (event.get('event_type') in ('quote', 'open', 'update') and institution
                and institution != message.get('counterparty_institution')
                and (_guard_handler('cg_collateral_issuer_only')(raw, institution)
                     or (event.get('event_type') != 'open' and message.get('message_direction') == 'sent'
                         and not re.search(r'对手|对方|机构|你行|你司|你们|收款方|付款方|融入方|融出方', raw)))):
            fields = {k: v for k, v in fields.items() if k != 'counterparty_institution_raw'}
            event = dict(event, fields=fields, field_sources={
                k: v for k, v in (event.get('field_sources') or {}).items() if k != 'counterparty_institution_raw'})
        if (event.get('event_type') == 'open' and not (reply or target or has_amount or has_rate)
                and not engine['_source_tenors'](raw) and not engine['_direction_from_source'](message, 'sender')
                and not _guard_handler('CG_NEW_REQUEST').search(raw)
                and not _guard_handler('cg_deal_intent')(raw)
                and not any(isinstance(v, str) and v and v in raw for k, v in fields.items() if k.endswith('_raw'))):
            continue
        if (event.get('event_type') == 'quote' and not has_amount and not has_rate
                and not engine['_source_tenors'](raw) and not engine['_explicit_quote_reprice'](raw)):
            # 无字段的引用只传递归属。须同时引用当轮和同一有效档位，不能借此补价量或混入其他档。
            refs = set(event.get('source_message_ids') or [])
            prior = refs - {current}
            if (fields or current not in refs or not prior or not any(prior <= aliases for aliases in cited_quotes)):
                continue
        # 无字段依据的单字称谓或代词不是改户动作，不能使本来没有业务的轮次产生变更。
        if (event.get('event_type') == 'update' and fields and not (reply or target)
                and not (event.get('clear_fields') or event.get('amount_delta_wan') or event.get('resolve_issues'))
                and all(k in ('our_account_raw', 'counterparty_account_raw', 'counterparty_institution_raw')
                        and isinstance(v, str) and len(v.strip()) < 2 for k, v in fields.items())):
            continue
        clear = event.get('clear_fields')
        if (event.get('event_type') == 'update' and clear and isinstance(clear, list)
                and not (fields or reply or target or event.get('resolve_issues') or event.get('amount_delta_wan'))
                and not engine['CLEAR_INSTRUCTION'].search(raw)
                and all(name in engine['CONTEXT_FIELDS'] and name.endswith('_raw') for name in clear)):
            # 模型用清空建议表达“未提供”时，只忽略唯一目标上全部为空且没有原始凭证的空操作。
            # 有任何已填项、未知字段或明确清空指令，交回原来的字段证据与成交保护。
            candidates = [i for i in state.get('inquiries') or [] if i.get('status') != 'cancelled'
                          and (not event.get('target_id') or event['target_id'] == i.get('inquiry_id'))]
            if (len(candidates) == 1 and all((candidates[0].get('fields') or {}).get(k) is None
                    and k not in (candidates[0].get('field_sources') or {}) for k in clear)):
                continue
        if (event.get('event_type') == 'update' and not (reply or target or has_amount or has_rate)
                and (not fields or set(fields) <= {'amount_wan', 'rate_pct'}
                     or (not engine['_source_tenors'](raw) and not engine['_direction_from_source'](message, 'sender')
                         and set(fields) <= {'funding_direction', 'tenor', 'amount_wan', 'rate_pct'}))
                and not event.get('clear_fields') and not event.get('amount_delta_wan')
                and not _guard_handler('CG_RESOLUTION').search(raw)):
            existing = [i for i in state.get('inquiries') or [] if i.get('status') != 'cancelled'
                        and (not event.get('target_id') or i.get('inquiry_id') == event.get('target_id'))]
            # 无待核事项的空解除建议不改变焦点，不把旧询价反向置为待核。
            if (len(existing) == 1 and not existing[0].get('issues')
                    and existing[0].get('review_status') != 'needs_clarification'
                    and existing[0].get('inquiry_id') not in (state.get('blocked_inquiries') or {})
                    and all((existing[0].get('fields') or {}).get(k) == value for k, value in fields.items())):
                continue
        if target and event.get('event_type') in ('update', 'cancel', 'ambiguous', 'ack', 'question'):
            # 显式目标不能被模型建议的其他询价或当前焦点替换。
            if event.get('target_id') and event['target_id'] not in targets:
                continue
            if not event.get('target_id') and state.get('inquiries'):
                if len(targets) != 1:
                    continue
                if len(active) > 1 or event['event_type'] in ('ack', 'question'):
                    event = dict(event, target_id=next(iter(targets)))
        ids = list(event.get('source_message_ids') or [])
        for values in (event.get('field_sources') or {}).values():
            if isinstance(values, list):
                ids.extend(values)
        if fields.get('rate_pct') is not None and not has_rate:
            basis = (event.get('field_sources') or {}).get('rate_pct') or ids
            if any((state.get('sources') or {}).get(mid, {}).get('rate_requires_review') for mid in basis):
                event = dict(event, fields={k: v for k, v in fields.items() if k != 'rate_pct'},
                             field_sources={k: v for k, v in (event.get('field_sources') or {}).items() if k != 'rate_pct'})
        if event.get('event_type') in ('open', 'quote') and closed_quotes.intersection(ids):
            continue
        if ids and current not in ids:
            # 明确引用允许取原报价作为本轮依据，新报价仍须来自当前消息。
            if event.get('event_type') == 'quote' or not allowed.intersection(ids):
                continue
        if event.get('event_type') == 'update':
            event = _funding_handler('fb_paired_account_update')(event, message, state, engine, _guard_handler)
        if len(parsed['events']) == 1 and event.get('event_type') in ('open', 'update'):
            event = _funding_handler('fb_restated_draft')(event, message, state, engine, _guard_handler)
        keep.append(event)
    # 一条明确的报息只出现一次。保护同一条里的不同期限、主体、金额门槛和分档条件。
    if (len(keep) > 1 and all(isinstance(x, dict) and x.get('event_type') == 'quote' for x in keep)
            and not (target or reply or has_amount or engine['_source_tenors'](raw))
            and len(engine['_rates'](raw)) == 1 and '\n' not in raw
            and not any(engine['_quote_limits'](raw).values())
            and not re.search(r'分别|每档|每家|分档|另|多笔|[、；;]', raw)):
        allowed_terms = {'funding_direction', 'rate_pct', 'tenor'}
        distinct, seen = [], set()
        for item in keep:
            values = item.get('fields') or {}
            if set(values) <= allowed_terms and values.get('rate_pct') in engine['_rates'](raw):
                # 目标、凭证、方向、期限或条件不同仍保留。独立档位不能阻止其他重复项去重。
                key = json.dumps({k: v for k, v in item.items() if k != 'reason'}, sort_keys=True)
                if key in seen:
                    continue
                seen.add(key)
            distinct.append(item)
        keep = distinct
    return dict(parsed, events=keep)


def prepare_money_model_prompt(message_json, state_json, history_json='[]', ocr_output='', security_base_state_json=''):
    """编号表在 Dify 代码节点间单独传递，不发给模型，也不写入状态与消息。"""
    refs = {}
    result = prepare_prompt(message_json, state_json, history_json, ocr_output, security_base_state_json, model_refs=refs)
    message = loads_workflow_field(result['message_json'], 'message')
    packet = {'refs': refs, 'scope': _money_ref_scope(message, refs, state_json)}
    result['model_refs_json'] = pack_workflow_field(packet, 'model_refs')
    return result



def _money_prompt_json(payload, state, message, limit=74999, *, model_refs=None):
    """仅缩小模型可见的历史，显式引用、待答目标和焦点不得被近期对象挤出。"""
    def encode(view):
        if model_refs is not None:
            view, refs = _money_model_view(view)
            model_refs.clear()
            model_refs.update(refs)
        return _compact_money_json(view)

    raw = encode(payload)
    if len(raw) <= limit:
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
    for recent in (48, 24, 12, 6, 3, 1, 0):
        for key in ('business_records', 'recent_messages', 'quotes', 'inquiries', 'collateral_context'):
            rows = payload.get(key)
            if isinstance(rows, list):
                view[key] = [row for i, row in enumerate(rows) if i >= len(rows) - recent or pinned(row)]
        raw = encode(view)
        if len(raw) <= limit:
            return raw
    raise ValueError('WORKFLOW_PROMPT_TOO_LARGE')


def prepare_prompt(message_json, state_json, history_json='[]', ocr_output='', security_base_state_json='', *, model_refs=None):
    e = _engine()
    message = loads_workflow_field(message_json, 'message')
    state = loads_workflow_object(state_json, 'state')
    original_state = loads_workflow_object(security_base_state_json, 'state') if security_base_state_json else copy.deepcopy(state)
    history = loads_workflow_field(history_json or '[]', 'history')
    security = _context_security_scan({'message': message, 'history': history, 'ocr_output': ocr_output})
    if security['verdict'] == 'block':
        return _security_prompt_output(message, original_state, security)
    if isinstance(history, list):
        history = [
            old for old in history
            if not isinstance(old, dict) or not (
                old.get('status') in ('needs_review', 'needs_clarification', 'security_blocked')
                or old.get('processing_status') in ('needs_clarification', 'security_blocked')
            )
        ][-16:]
        history = scope_history(history, 'money')
    has_ocr_text = isinstance(ocr_output, str) and bool(ocr_output.strip())
    needs_ocr = (
        message.get('content_type') in ('image', 'mixed')
        or bool(re.search(r'\[/pic/[^\]]+\]', str(message.get('raw_text') or ''), re.I))
    )
    if needs_ocr and (not has_ocr_text):
        if message.get('content_type') == 'mixed':
            scoped, reason = message_scope(message, 'money')
            if reason:
                base = e['load_state'](original_state, scoped)
                return dict(_money_ignored(scoped, base, reason), payload_json='', message_json='{}',
                            collateral_mode='no', security_blocked='yes')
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
                e['_record_source'](original_state, message, bind_peer=False)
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
                        'message_json': pack_workflow_field(message, 'message'),
                        'collateral_mode': 'no',
                        'security_blocked': 'yes',
                    },
                )
                return packed
        else:
            message.setdefault('source_raw_text', message['raw_text'])
            # OCR 转录同义词归一化（只作用于 OCR 文本，聊天原文保留在 source_raw_text）；留痕原文与替换明细。
            trace = _ocr_trace(transcription)
            transcription = trace['ocr_text_normalized'] or transcription
            message['ocr_text_raw'] = trace['ocr_text_raw']
            message['ocr_text_normalized'] = trace['ocr_text_normalized']
            message['ocr_replacements'] = trace['ocr_replacements']
            message['raw_text'] = (message['raw_text'] + '\n' + transcription).strip()
            message['transcription'] = transcription
            message['ocr_status'] = 'ok'
    message, reason = message_scope(message, 'money')
    if reason:
        base = e['load_state'](original_state, message)
        return dict(_money_ignored(message, base, reason), payload_json='', message_json='{}',
                    collateral_mode='no', security_blocked='yes')
    message = scope_reply(message, 'money')
    payload = e['model_prompt_payload'](message, state, scope_history(history, 'money'))
    payload['business_records'] = list(_amendment_handler('am_sync')(state).values())
    payload['reference'] = {'reply_to_message_id': message.get('reply_to_message_id'), 'reply_reference': e['_message_model_view'](message).get('reply_reference')}
    raw = message['raw_text']
    collateral = bool(re.search('(?:验|兑|对|看)(?:一下|一波|看|对)?券|债券(?:代码|清单)|证券代码|券码|折扣|折算|券.*(?:通过|过了|没过)|\\b\\d{6,12}\\.[A-Za-z]{2,4}\\b', raw))
    if collateral:
        # 模型只看当前验券事实，历史行和版本选择在确定性归约时重新核对完整状态。
        context = payload['collateral_context'] = []
        for record in state.get('collateral_records') or []:
            view = {k: record[k] for k in (
                'record_id', 'kind', 'source_message_ids', 'source_message_id', 'inquiry_id', 'deal_id',
                'request_sender_id', 'request_direction', 'list_revision', 'result_revision', 'status',
                'borrower_account_raw', 'lender_account_raw', 'tenor', 'reply_status') if record.get(k) is not None}
            view['bond_items'] = [{k: b[k] for k in (
                'bond_code', 'market', 'bond_name_raw', 'row_id', 'row_version', 'face_amount_wan',
                'quantity', 'quantity_unit', 'eligibility', 'discount_ratio') if b.get(k) is not None}
                for b in record.get('bond_items') or []]
            context.append(view)
    payload = e['_model_projection'](payload)
    return {'payload_json': _money_prompt_json(payload, state, message, model_refs=model_refs),
            'message_json': pack_workflow_field(message, 'message'),
            'collateral_mode': 'yes' if collateral else 'no', 'security_blocked': 'no',
            **{key: '' for key in _MONEY_END_KEYS}}


def contextual_result(model_output, message_json, state_json, master_data_json='[]', security_base_state_json='', model_refs_json=''):
    message = loads_workflow_field(message_json, 'message')
    master_data_json = _unpack_master_data_field(master_data_json)
    e = _engine()
    state = e['load_state'](state_json, message)
    security_base_state = loads_workflow_object(security_base_state_json, 'state') if security_base_state_json else copy.deepcopy(state)
    try:
        parsed_for_scan, repeated = _decode_event_output(model_output)
    except (ValueError, TypeError):
        parsed_for_scan, repeated = model_output, False
    security = _context_security_scan({'message': message, 'raw_model_output': model_output, 'model_output': parsed_for_scan})
    if security['verdict'] == 'block':
        return _security_context_output(message, security_base_state, security)
    message, reason = message_scope(message, 'money')
    if reason:
        return _money_ignored(message, state, reason)
    message = scope_reply(message, 'money')
    plan = _money_plan(message, state, e)
    refs = None
    if model_refs_json != '':
        try:
            refs = _money_bound_refs(model_refs_json, message, state_json)
            if not plan:
                parsed_for_scan = _money_restore_events(parsed_for_scan, refs)
                parsed_for_scan = _money_current_events(parsed_for_scan, message, state)
        except (TypeError, ValueError):
            # 目标或来源失配时不允许变更询价、同步旧账本、生成草稿或使宿主再次尝试归属。
            unchanged = e['load_state'](security_base_state, message)
            result = e['_state_output'](unchanged, [], message, 'needs_clarification')
            result.update(final_results=[], targets_reconciled=True, deals_synced=True,
                          entity_lookup_requests=[], deal_results=[], business_records=[],
                          message_analysis={'observation_only': True},
                          issues=[{'message_id': message['message_id'], 'code': 'SOURCE_ID_INVALID'}],
                          review_flags=[{
                              'source': 'repo-rules',
                              'code': 'SOURCE_ID_INVALID',
                              'reason': '模型引用的目标或来源编号无效，已拦截未变更状态',
                              'target_ref': message['message_id'],
                          }])
            return _pack_money_output(result)
    if plan:
        result = _money_post_units(message, state, plan, e, master_data_json, parsed_for_scan,
                                   refs, repeated)
    else:
        result = _money_post_turn(parsed_for_scan, message, state, security_base_state, master_data_json, e, repeated)
    return _pack_money_output(result)


def _money_post_turn(parsed_for_scan, message, state, security_base_state, master_data_json, e, repeated):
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
        if not (special.get('message_analysis') or {}).get('observation_only') and (
                not special.get('independent_market') or (detail or {}).get('mixed')):
            special = _attach_collateral(special, message, candidate=detail)
        _funding_handler('fb_annotate_quotes')(special, message, state, e)
        special = _amendment_handler('am_finalize')(special, message)
        if guard_actions:
            special.setdefault('message_analysis', {})['model_guard_actions'] = guard_actions
        special = _finalize_money_workflow_result(special, message, security_base_state, master_data_json, fast_path=False)
        return special
    structured = _context_market_events(message, e, state)
    parsed_input = {'events': structured} if structured is not None else parsed_for_scan
    output = e['finish_context'](parsed_input, message, state)
    items = parsed_for_scan.get('collateral_items') if isinstance(parsed_for_scan, dict) else None
    result = loads_workflow_object(output['result_json'], 'result')
    result['state'] = loads_workflow_object(output['state_json'], 'state')
    result = _attach_collateral(result, message, model_items=items, candidate=detail)
    _funding_handler('fb_annotate_quotes')(result, message, state, e)
    result = _amendment_handler('am_finalize')(result, message)
    if guard_actions:
        result.setdefault('message_analysis', {})['model_guard_actions'] = guard_actions
    result = _finalize_money_workflow_result(result, message, security_base_state, master_data_json, fast_path=False)
    return result
