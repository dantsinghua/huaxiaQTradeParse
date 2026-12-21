"""Pure Code-node adapters for contextual Dify workflow."""
import copy
import hashlib
import json
import re

if 'message_scope' not in globals():
    from huaxia.message_scope import message_scope, scope_history, scope_reply

if 'slot_entity_type' not in globals():
    from huaxia.identity import collateral_own_account, counterparty_org_text, slot_entity_type

if 'pack_workflow_object' not in globals():
    from huaxia.workflow_wire import (
        loads_workflow_field, loads_workflow_object, pack_workflow_field, pack_workflow_object,
        restore_workflow_object, workflow_side_json,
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
    if not preserve_input and state.get('blocked_inquiries') == {}:
        state.pop('blocked_inquiries')
    raw = _compact_money_json(state)
    if len(raw) <= max_chars:
        return raw

    # 领取时的快照优先无损传输。压缩也超过节点预算时沿用已有大状态降级策略。
    if preserve_input:
        try:
            return pack_workflow_object(state, 'state', max_chars)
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
        older = [row for row in items if row.get(key) not in keep]
        keep.update(row.get(key) for row in older[-window:])
        return [row for row in items if row.get(key) in keep]

    state['inquiries'] = keep_recent(
        inqs, 'inquiry_id', lambda i: i.get('status') not in ('cancelled', 'confirmed'), prot_inqs, 15,
    )
    state['quotes'] = keep_recent(
        state.get('quotes') or [], 'quote_id', _money_quote_active, prot_quotes, 10,
    )
    live_inqs = {i['inquiry_id'] for i in state['inquiries'] if i.get('inquiry_id')}
    if isinstance(state.get('money_price_memory'), dict):
        scope = [state.get(k) for k in ('source_account_id', 'conversation_id', 'business_date')]
        live_keys = {json.dumps([*scope, iid], ensure_ascii=False) for iid in live_inqs}
        state['money_price_memory'] = {k: v for k, v in state['money_price_memory'].items() if k in live_keys}
    live = live_inqs | {q['quote_id'] for q in state['quotes'] if q.get('quote_id')}
    for item in state['inquiries'] + state['quotes']:
        if item.get('business_quote_id'):
            live.add(item['business_quote_id'])
    registry = state.get('business_quotes')
    if isinstance(registry, dict):
        state['business_quotes'] = {
            k: v for k, v in registry.items()
            if k in live or (isinstance(v, dict) and v.get('entity_id') in live)
        }
        live.update(state['business_quotes'])
    links = state.get('message_quote_links')
    if isinstance(links, dict):
        state['message_quote_links'] = {
            mid: [target for target in ids if target in live]
            for mid, ids in links.items() if ids and any(target in live for target in ids)
        }
    if isinstance(state.get('blocked_inquiries'), dict):
        state['blocked_inquiries'] = {k: v for k, v in state['blocked_inquiries'].items() if k in live_inqs}
        if not preserve_input and not state['blocked_inquiries']:
            state.pop('blocked_inquiries')
    if isinstance(state.get('resolved_entities'), dict):
        re_cache = state['resolved_entities']
        live_acct_names = set()
        for row in [*(state.get('inquiries') or []), *(state.get('deals') or [])]:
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
            state['resolved_entities'] = {'accounts': kept_accts, 'bonds': kept_bonds}
        else:
            state.pop('resolved_entities', None)
    for key in ('focus_id', 'focus_inquiry_id', 'focus_quote_id'):
        if state.get(key) and state[key] not in live:
            state[key] = None
    if (state.get('pending_question') or {}).get('target_id') not in live_inqs | {None}:
        state['pending_question'] = None

    hard, active = _money_protected_source_ids(state, current_mid, prot_inqs, prot_quotes)
    keep_sources = hard | active | set(state.get('message_quote_links') or {})
    seen = state.get('seen_message_ids') or []
    # 引擎维护自己的消息幂等窗口，不能在传输时把尚在窗口内的早期消息误作新消息。
    keep_sources.update(seen)
    if isinstance(state.get('sources'), dict):
        state['sources'] = {k: v for k, v in state['sources'].items() if k in keep_sources}
    if isinstance(state.get('amendment_messages'), dict):
        amendments = state['amendment_messages']
        keep_am = set(list(amendments)[-20:]) | hard
        state['amendment_messages'] = {k: v for k, v in amendments.items() if k in keep_am}
    for key, window in (('issues', 40), ('ack_proposals', 10)):
        if isinstance(state.get(key), list):
            state[key] = state[key][-window:]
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
    for idx, inq in enumerate(all_inqs, 1):
        if inq.get('status') == 'cancelled':
            continue
        iid = str(inq.get('inquiry_id') or f'inq-{idx}')
        inf = inq.get('fields') or {}
        _add_slot(f'{iid}#our_account', 'our_account', inf.get('our_account_raw'))
        _add_slot(f'{iid}#cp_inst', 'counterparty_institution', counterparty_org_text(inf))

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
    result_with_state = _match_standard_names(result_with_state, master_data_json, message)
    result_with_state['entity_lookup_requests'] = _build_money_entity_lookup_requests(result_with_state, message)
    project_fn(message, result_with_state, es_resolved=resolved, fast_path=fast_path)
    return result_with_state


def _pack_money_output(result_with_state, *, extra=None):
    res = {k: v for k, v in result_with_state.items() if k != 'state'}
    for row_key in ('business_rows', 'money_rows', 'money_row_links'):
        res.setdefault(row_key, [])
    state = result_with_state.get('state') if isinstance(result_with_state.get('state'), dict) else {}
    mid_str = str(res.get('message_id') or '')
    if 'entity_lookup_requests' not in res:
        res['entity_lookup_requests'] = _build_money_entity_lookup_requests(result_with_state)
    state_json_str = _compact_money_state(
        state, current_mid=mid_str, max_chars=74000,
        preserve_input=res.get('processing_status') in ('security_blocked', 'duplicate'),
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
    if not re.search(r'改|更正|写错|调(?:整|到|为|量)|换(?:户|成|为)|撤|取消|作废|确认成交|都成交|全成交|成交了|(?i:\bdone\b)', text):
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
    if _money_needs_historical_reference(text, message, state, e):
        return _funding_handler('fb_fact')(
            message, state, e, 'HISTORICAL_REFERENCE_REQUIRED',
            warning='跨日修改请引用原消息，当前未变更任何单据',
        ), None
    if _verification_ack_without_target(message, state):
        return _funding_handler('fb_fact')(message, state, e, 'COLLATERAL_ACK', ordinary_reply=True), None
    if (_volume_change_notice(text) and message.get('source_text_complete') is not False
            and not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot',
                                                'target_quote_id', 'target_ordinal'))):
        return _funding_handler('fb_fact')(message, state, e, 'VOLUME_CHANGE_NOTICE', ordinary_reply=True), None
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
    engine['_record_source'](state, message)
    item = state['sources'][message['message_id']]
    original = item.pop('source_raw_text', None)
    if reason == 'WITHDRAWN_COPY' and message.get('withdrawn_message_id'):
        item['withdrawn_message_id'] = message['withdrawn_message_id']
    item.update(raw_text='', ignored_reason=reason,
                _raw_text_sha256=hashlib.sha256(str(original or '').encode('utf-8')).hexdigest())


def _money_ignored(message, state, reason):
    engine = _engine()
    mid = message['message_id']
    status = 'ok'
    prior = state.get('sources', {}).get(mid) or {}
    if mid in state['seen_message_ids'] or mid in state.get('message_quote_links', {}):
        original = message.get('source_raw_text') or ''
        same = (prior.get('_raw_text_sha256') == hashlib.sha256(original.encode('utf-8')).hexdigest()
                and all(prior.get(k) == message.get(k) for k in ('sender_id', 'message_time', 'message_direction')))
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
                                 'money_effect_blocked': True, 'primary_intent_cn': '已忽略'},
               business_rows=[], money_rows=[], message_intents=[], entity_lookup_requests=[],
               targets_reconciled=True, deals_synced=True, business_records=[], deal_results=[],
               collateral_results=[], quote_results=[], amendment_results=[], message_items=[],
               issues=([{'code': 'MESSAGE_ID_CONTENT_CONFLICT', 'message_id': mid}]
                       if status == 'needs_clarification' else []))
    return _pack_money_output(out)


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
        return dict(output, fast='yes', image_mode='no', message_json='{}',
                    security_base_state_json=output['state_json'], history_json='[]', master_data_json='[]')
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
                prev, ignored = message_scope(old, 'money')
                if ignored:
                    _money_ignored_source(e, state, prev, ignored)
                else:
                    e['_record_source'](state, prev)
    history = scope_history(history, 'money')
    message, reason = message_scope(message, 'money', images_present=images_present)
    if reason:
        result = _money_ignored(message, state, reason)
        return dict(result, fast='yes', image_mode='no', security_base_state_json=result['state_json'],
                    message_json='{}', history_json='[]', master_data_json='[]')
    message = scope_reply(message, 'money')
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
    elif (text_fast and len(raw) <= 36 and re.search('谢谢|感谢|辛苦|多谢', raw)
          and not re.sub(r'谢谢|感谢|辛苦|多谢|麻烦|老板|老师|经理|您好|你好|你|您|早上|上午|下午|晚上|'
                         r'好(?:的)?|了|啦|哈|呀|啊|哒|嗯|嘞|滴|呢|哦|噢|[,，.!！。~～\s]', '', raw)):
        # 单纯致谢没有机构、账户或交易员依据。带有明确交易动作的句子仍走原流程。
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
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
        fast = _finalize_money_workflow_result(fast, message, security_base_state, master_data_json)
        return _pack_money_output(
            fast,
            extra={
                'fast': 'yes',
                'image_mode': 'yes' if (kind in ('image', 'mixed') or (images_present and bool(re.search(r'\[/pic/[^\]]+\]', raw, re.I)))) else 'no',
                'security_base_state_json': _compact_money_state(
                    copy.deepcopy(security_base_state),
                    current_mid=security_base_state.get('last_message_id'),
                    max_chars=70000, preserve_input=True,
                ),
                'message_json': pack_workflow_field(message, 'message'),
                'history_json': pack_workflow_field(history, 'history'),
                'master_data_json': pack_workflow_field(master_data_json, 'master'),
            },
        )
    return {
        'fast': 'no',
        'image_mode': 'yes' if (kind in ('image', 'mixed') or (images_present and bool(re.search(r'\[/pic/[^\]]+\]', raw, re.I)))) else 'no',
        'security_base_state_json': _compact_money_state(
            copy.deepcopy(security_base_state),
            current_mid=security_base_state.get('last_message_id'),
            max_chars=70000, preserve_input=True,
        ),
        'result_json': '{}',
        'state_json': _compact_money_state(state, current_mid=message.get('message_id'), max_chars=70000),
        'processing_status': '',
        'message_json': pack_workflow_field(message, 'message'),
        'history_json': pack_workflow_field(history, 'history'),
        'master_data_json': pack_workflow_field(master_data_json, 'master'),
        'collateral_results_json': '[]',
        'quote_results_json': '[]',
        'business_records_json': '[]',
        'amendment_results_json': '[]',
        'message_analysis_json': '{}',
        'deal_results_json': '[]',
        'entity_lookup_requests_json': '[]',
    }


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
    if reply:
        pins.update((state.get('message_quote_links') or {}).get(reply) or ())
    pins.discard(None)
    pins.discard('')
    for row in payload.get('business_records') or ():
        if row.get('quote_id') in pins or (reply and reply in (row.get('message_ids') or ())):
            if row.get('entity_id'):
                pins.add(row['entity_id'])

    def pinned(row):
        return (any(row.get(k) in pins for k in ('quote_id', 'entity_id', 'inquiry_id', 'business_quote_id'))
                or bool(reply and (row.get('message_id') == reply or row.get('source_message_id') == reply
                                   or reply in (row.get('message_ids') or ()))))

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
        payload['collateral_context'] = state.get('collateral_records', [])[-5:]
    payload = e['_model_projection'](payload)
    return {'payload_json': _money_prompt_json(payload, state, message, model_refs=model_refs),
            'message_json': pack_workflow_field(message, 'message'),
            'collateral_mode': 'yes' if collateral else 'no', 'security_blocked': 'no',
            **{key: '' for key in _MONEY_END_KEYS}}


def contextual_result(model_output, message_json, state_json, master_data_json='[]', security_base_state_json='', model_refs_json=''):
    message = loads_workflow_field(message_json, 'message')
    if isinstance(master_data_json, str) and '_hx_archive_v1' in master_data_json:
        master_data_json = loads_workflow_field(master_data_json, 'master')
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
    if model_refs_json != '':
        try:
            refs = _money_bound_refs(model_refs_json, message, state_json)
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
        if guard_actions:
            special.setdefault('message_analysis', {})['model_guard_actions'] = guard_actions
        special = _finalize_money_workflow_result(special, message, security_base_state, master_data_json, fast_path=False)
        return _pack_money_output(special)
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
    return _pack_money_output(result)
