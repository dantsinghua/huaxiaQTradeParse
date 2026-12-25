"""现券上下文引擎：引用上下文、应答语语义、言语行为分类与审计追踪（_ReportCtx）。"""
from __future__ import annotations

import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        ACCOUNT_KEYWORDS_RE, ACK_CTX_CONSIDER_RE, ACK_CTX_DEAL_INTENT_RE, ACK_CTX_MODIFY_RE,
        ACK_CTX_NEGATION_RE, ACK_ONLY_RE, AVAILABILITY_ASK_RE, BOND_CODE_FULL_RE, BROKER_HIT_RE, CONDITIONAL_RE,
        CONFIRM_NEGATION_GUARD_RE, CONTEXTUAL_AGREE_CONFIRM_RE, COUNTER_EXEC_CONFIRM_RE, COUNTER_GVN_CONFIRM_RE,
        COUNTER_TKN_CONFIRM_RE, FUZZY_CATEGORY_ALIASES, HOLD_FIRM_RE, MARKET_TRADE_REF_RE, NEW_BOND_NAME_RE,
        ORAL_DONE_RE, OUR_BUY_DEAL_WORD_RE, OUR_HIT_OFR_CONFIRM_RE, OUR_SELL_DEAL_WORD_RE,
        OUR_TAKE_BID_CONFIRM_RE, PARTIAL_ELEMENT_ACK_RE, PURE_ACK_RE, QUESTION_MARKER_RE, SETTLEMENT_TOKEN_RE,
        TENOR_TOKEN_RE, _ACK_PROCESS_RE, _ACK_TASK_AFTER_MODAL, _ACTION_RESIDUAL_RE, _AMEND_REFUSAL,
        _AT_TRADE_OFFER, _BOND_IDENTITY_CHANGE, _CN_NUM_RESIDUAL_RE, _DOCUMENT_OBJECT_RE, _DURATION_RE,
        _EXPLICIT_QUOTE_DIR_RE, _LOT_ACTION_RE, _NEW_INQUIRY_VOLUME_RE, _PRICED_DEAL, _amends_deal_volume,
        _bond_identity_conflict, _bond_name_extension, _instrument_spans, _mask_market_trades,
        _mask_quote_metadata, _matches_anchor, _norm_bond_name_key, _norm_compare_text, _strip_confirm_decor,
        classify_bond_category, extract_identity_profile, norm_spot_text, parse_deal_tickets,
        parse_single_volume, parse_volume_expr, resolve_shorthand_yield, split_code_market, spot_sized_action,
        strip_broker_decor, strip_placeholder_noise,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _bond_key, _bond_mention_starts, _build_bond_aliases, _business_date,
        _closed_quote_ids, _deal_by_id, _deal_chain, _deal_on_message_day, _extract_new_bond_from_line,
        _field_anchor_key, _find_anchor_key, _inquiry_by_id, _inquiry_on_message_day, _is_focus_closed,
        _link_message_entity, _match_explicit_bonds_in_text, _mentioned_terms, _num_close, _same_recent_dialog,
        _single_name_evidence, _ticket_institutions, _upsert_bond_anchor,
    )

def _priced_deal_statement(text: str, state: dict) -> tuple[dict | None, str]:
    """只把独立的明价成交分句作为成交。市场来源、时间戳、否定和报价动作都不能充当券名。"""
    if '成交' not in text:
        return None, text
    header, sep, tail = text.rpartition('\n')
    clause, *remaining = re.split(r'[,，;；]', strip_broker_decor(tail), maxsplit=1)
    rest = remaining[0] if remaining else ''
    match = _PRICED_DEAL.search(clause)
    if not match or not 0.3 <= float(match['price']) <= 15:
        return None, text
    prefix = clause[:match.start()].strip()
    if rest and not re.match(r'\s*(?:你|您|我)\s*(?:bid|ofr|offer)\s*[:：]?\s*\d', rest, re.I):
        return None, text
    code = market = name = None
    if prefix:
        if re.search(r'市场|最新|成交|今天|昨日|前笔|上笔|早盘|二级市场|参考|[?？:：]|不|没|如果', prefix):
            return None, text
        code, market, name, spans = _extract_new_bond_from_line(prefix)
        anchors, found = _match_explicit_bonds_in_text(state, prefix)
        if len(anchors) == 1 and not code:
            code, market, name = (anchors[0].get(k) for k in ('bond_code', 'market', 'bond_name'))
        leftover = list(prefix)
        for start, end in spans + found:
            leftover[start:end] = ' ' * (end - start)
        if not (code or name) or ''.join(leftover).strip(' ()（）'):
            return None, text
    elif header:
        # 券名单独占一行时，不能把明示价挂到会话中另一张恰好未结的询价。
        heads = [line.strip() for line in header.splitlines() if line.strip()]
        mentioned = {}
        for line in heads:
            c, m, n, _ = _extract_new_bond_from_line(line)
            if c or n:
                mentioned[_bond_key(c, n)] = (c, m, n)
            else:
                for anchor in _match_explicit_bonds_in_text(state, line)[0]:
                    mentioned[anchor['bond_key']] = (anchor.get('bond_code'), anchor.get('market'), anchor.get('bond_name'))
        if len(mentioned) == 1:
            code, market, name = next(iter(mentioned.values()))
            if len(heads) == 1 and _bond_only_keys(state, heads[0]):
                header = ''
        elif len(mentioned) > 1:
            return {'yield_pct': float(match['price']), 'price_form': '收益率', 'multiple_bonds': True}, header
    return {
        'yield_pct': float(match['price']), 'price_form': '收益率',
        'bond_code': code, 'market': market, 'bond_name': name,
    }, (header + sep + rest).strip()


class _SegRecorder:
    def __init__(self, segment_id: str, text: str, span: tuple[int, int] | None, synthetic: bool = False) -> None:
        self.segment_id = segment_id
        self.text = text
        self.span = list(span) if span is not None else None
        self.synthetic = synthetic
        self.gate_reason: str | None = None
        self.ambiguous = False
        self.consumed: list[dict] = []
        self.candidate_refs: list[str] = []
        self.target_refs: list[str] = []
        self.speech_act: str | None = None
        self.written_fields: list[str] = []
        self.last_proposer: str | None = None

    def add_consumed(
        self,
        start: int,
        end: int,
        kind: str,
        value=None,
        *,
        field: str | None = None,
        side: str | None = None,
    ) -> None:
        if start < 0 or end <= start or end > len(self.text):
            return
        self.consumed.append({
            'start': int(start),
            'end': int(end),
            'kind': kind,
            'value': self.text[start:end] if value is None else value,
            'field': field,
            'side': side,
        })


class _ReportCtx:
    """规则层埋点收集器（不传 segment_sink 时完全不实例化，零运行时开销）。"""

    def __init__(self, sink: list, mid: str, message: dict) -> None:
        self.sink = sink
        self.mid = mid
        self.text_basis = norm_spot_text(str(message.get('raw_text') or ''))
        self.run_seq = 1 + sum(
            1 for r in sink if isinstance(r, dict) and r.get('kind') == 'message' and str(r.get('message_id')) == mid
        )
        self.seg_counter = 0
        self.cursor = 0
        self.cur: _SegRecorder | None = None
        self.quote_lines: list[dict] = []
        self.deal_lines: list[dict] = []

    def open_line(self, text: str, *, synthetic: bool = False) -> _SegRecorder:
        if self.cur is not None:
            self.close_line()
        self.seg_counter += 1
        sid = f's{self.seg_counter}'
        span = None
        syn = synthetic
        if not syn and text:
            idx = self.text_basis.find(text, self.cursor)
            if idx < 0:
                idx = self.text_basis.find(text)
            if idx >= 0:
                span = (idx, idx + len(text))
                self.cursor = max(self.cursor, idx + len(text))
            else:
                syn = True
        self.cur = _SegRecorder(sid, text, span, syn)
        return self.cur

    def gate(self, reason: str, *, speech_act: str | None = None) -> None:
        if self.cur is not None:
            self.cur.gate_reason = reason
            if speech_act:
                self.cur.speech_act = speech_act

    def mark_ambiguous(self, cands: list[str]) -> None:
        if self.cur is not None:
            self.cur.ambiguous = True
            self.cur.candidate_refs = list(dict.fromkeys(cands))[:6]

    def close_line(self, force_status: str | None = None) -> None:
        seg = self.cur
        if seg is None:
            return
        self.cur = None
        chars = list(seg.text)
        for c in seg.consumed:
            for i in range(max(0, c['start']), min(len(chars), c['end'])):
                chars[i] = ' '
        residual = ''.join(chars)
        if force_status:
            status = force_status
        elif seg.gate_reason:
            status = 'HARD_GATED'
        elif seg.ambiguous and len(seg.candidate_refs) >= 2:
            status = 'AMBIGUOUS'
        else:
            has_unconsumed_num = bool(re.search(r'\d', residual)) or bool(_CN_NUM_RESIDUAL_RE.search(residual))
            already_acted = bool(
                seg.written_fields
                or seg.speech_act in ('PURE_CONFIRM', 'PARTIAL_CONFIRM', 'SUPPLEMENT_ONLY')
                or (seg.target_refs and seg.speech_act in ('QUOTE_PROPOSE',))
            )
            if has_unconsumed_num:
                status = 'UNRESOLVED'
            elif already_acted:
                status = 'RESOLVED'
            elif _ACTION_RESIDUAL_RE.search(residual) or re.search(r'量|价', residual):
                status = 'UNRESOLVED'
            elif seg.target_refs:
                status = 'RESOLVED'
            else:
                status = 'IGNORED'
        if status == 'UNRESOLVED' and not seg.speech_act:
            seg.speech_act = 'UNKNOWN_ACT'
        if status == 'RESOLVED' and seg.target_refs and not seg.candidate_refs:
            seg.candidate_refs = list(seg.target_refs)
        self.sink.append({
            'kind': 'segment',
            'message_id': self.mid,
            'run_seq': self.run_seq,
            'segment_id': seg.segment_id,
            'text': seg.text,
            'span': seg.span,
            'synthetic': seg.synthetic,
            'status': status,
            'gate_reason': seg.gate_reason,
            'consumed': seg.consumed,
            'candidate_refs': list(dict.fromkeys(seg.candidate_refs))[:6],
            'target_refs': list(dict.fromkeys(seg.target_refs)),
            'speech_act': seg.speech_act,
            'written_fields': list(dict.fromkeys(seg.written_fields)),
            'last_proposer': seg.last_proposer,
        })

    def record_hint_result(self, source_patch_id: str, applied: bool, reason: str) -> None:
        self.sink.append({
            'kind': 'hint_result',
            'message_id': self.mid,
            'run_seq': self.run_seq,
            'source_patch_id': source_patch_id,
            'applied': bool(applied),
            'reason': reason,
        })

    def finish_message(self) -> None:
        if self.cur is not None:
            self.close_line()
        self.sink.append({
            'kind': 'message',
            'message_id': self.mid,
            'run_seq': self.run_seq,
            'text_basis': self.text_basis,
            'quote_lines': list(self.quote_lines),
            'deal_lines': list(self.deal_lines),
        })


def _quantity_view(state, text):
    """改量预判只看本次指令。等长遮蔽标的及参考成交，原文留给后续逐行定位。"""
    if len(text) > 500 or not re.search(r'改|更正|调整|变更|换|现在|现改', text):
        return text, None
    anchors, known = _match_explicit_bonds_in_text(state, text)
    explicit = _instrument_spans(text)
    if anchors and any(not any(c<=a and b<=d for c,d in known) for a,b in explicit):
        # 一段已知简称不能授权吞掉同句未命中的完整券码、市场或期次。
        anchors=[]
    view = list(text)
    for a, b in (*known, *explicit):
        view[a:b] = ' ' * (b - a)
    result = _mask_market_trades(''.join(view), [])
    return result, anchors if known or explicit else None


def _has_explicit_live_deal_ref(state: dict, message: dict) -> dict | None:
    ref = _build_reference_context(state, message)
    if ref.get('readonly_recovered'):
        return None
    if not (ref.get('has_reference') or message.get('target_quote_id')):
        return None
    return _reply_targets_deal(state, message)


def _build_reference_context(state: dict, message: dict) -> dict:
    """归纳当前消息的引用：被引消息编号、可用的被引原文（快照优先）、被引消息已识别出的报价/询价/成交 ID。"""
    rr = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
    snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
    rctx = message.get('reply_context') if isinstance(message.get('reply_context'), dict) else None
    ref_mid = str(message.get('reply_to_message_id') or rr.get('message_id') or (snap or {}).get('message_id')
                  or (rctx or {}).get('message_id') or '').strip() or None
    snap_text = str((snap or {}).get('raw_text') or (snap or {}).get('text') or '')
    stored_src = (state.get('sources') or {}).get(ref_mid) if ref_mid else None
    stored_text = str((stored_src or {}).get('raw_text') or '') if isinstance(stored_src, dict) else ''
    text, source, diverged = '', None, False
    if snap_text.strip():
        text, source = snap_text, 'reply_snapshot'
        if stored_text.strip():
            a, b = _norm_compare_text(snap_text), _norm_compare_text(stored_text)
            # 会话状态里的原文可能因压缩被截断（100/240/500 字），只比较已保留的前缀
            truncated_prefix = a.startswith(b) and len(stored_text) >= 100
            diverged = not (a == b or truncated_prefix)
    elif stored_text.strip():
        text, source = stored_text, 'state_source'
    elif rctx and str(rctx.get('raw_text') or '').strip():
        text, source = str(rctx['raw_text']), 'reply_context'
    linked_ids = list((state.get('message_quote_links') or {}).get(ref_mid, [])) if ref_mid else []
    if ref_mid and not linked_ids:
        linked_ids = [row[1] for row in (state.get('turn_links') or {}).get(ref_mid, ())
                      if isinstance(row, (tuple, list)) and len(row) == 3 and row[1]]
    # 会话压缩可能先移除旧消息索引，仍可用实体保留的来源编号恢复真实引用关系。
    if ref_mid and not linked_ids:
        for group, key in (('inquiries', 'inquiry_id'), ('quotes', 'quote_id')):
            for item in state.get(group) or []:
                if ref_mid in (item.get('source_message_ids') or []) or ref_mid in (
                    item.get('created_message_id'), item.get('source_message_id'), item.get('updated_message_id')
                ):
                    linked_ids.append(item[key])
    if ref_mid:
        # 压缩后来源索引可能只剩父询价。确认链中的真实消息号仍能精确定位原成交。
        for deal in state.get('deals', ()):
            if deal.get('deal_id') not in linked_ids and (
                deal.get('source_message_id') == ref_mid or any(c.get('message_id') == ref_mid for c in _deal_chain(deal))
            ):
                linked_ids.append(deal['deal_id'])
    readonly_recovered = bool(
        ref_mid
        and stored_src is None
        and not linked_ids
        and (snap_text.strip() or (rctx and str(rctx.get('raw_text') or '').strip()))
    )
    # 历史投影只允许补充与真实消息属于同一对象的线索，不能覆盖状态里已保存的来源。
    if rctx:
        state_has_ref = bool(linked_ids) or stored_src is not None
        parents = {d.get('inquiry_id') for d in state['deals'] if d.get('deal_id') in linked_ids}
        existing_by_group = {
            group: {o.get(key) for o in (state.get(group) or ()) if isinstance(o, dict) and o.get(key)}
            for group, key in (('inquiries', 'inquiry_id'), ('quotes', 'quote_id'), ('deals', 'deal_id'))
        }
        rctx_recovered = []
        for group, key in (('inquiries', 'inquiry_id'), ('quotes', 'quote_id'), ('deals', 'deal_id')):
            for item in rctx.get(group) or ():
                if not isinstance(item, dict) or not item.get(key):
                    continue
                eid = item[key]
                if state_has_ref:
                    if eid not in linked_ids and not (group == 'inquiries' and eid in parents):
                        diverged = True
                else:
                    if eid in existing_by_group[group]:
                        diverged = True
                    elif eid not in rctx_recovered:
                        rctx_recovered.append(eid)
        if not diverged and rctx_recovered:
            linked_ids.extend(rctx_recovered)
            readonly_recovered = True
    return {
        'ref_message_id': ref_mid,
        'has_reference': bool(ref_mid or text.strip()),
        'text': text,
        'text_source': source,
        'linked_ids': linked_ids,
        'diverged': diverged,
        'readonly_recovered': readonly_recovered,
        'context': rctx,
    }


def _lot_reference_ids(message: dict, reference: dict | None) -> set[str]:
    """明确指定的报价编号优先于整条被引消息中的关联编号。"""
    explicit = message.get('target_quote_id') or (reference or {}).get('resolved_offer_id')
    if explicit:
        return {str(explicit)}
    return {str(key) for key in (reference or {}).get('linked_ids') or [] if key}


def _lot_is_referenced(item: dict, refs: set[str]) -> bool:
    return bool(refs) and (
        any(item.get(k) in refs for k in ('inquiry_id', 'business_quote_id', 'quote_id', 'deal_id'))
        or bool(refs.intersection(item.get('related_quote_ids') or []))
    )


def _stale_offer_reply(state, message, reference, text):
    """同一报价编号升版后，旧消息仍可定位改口对象，不能授权承接新价量。"""
    source_id = reference.get('ref_message_id')
    if (_is_pure_ack(text) or re.search(r'成交|拍板|^(?:点|拿|收|要)(?:了|吧)?$|\bdone\b', text, re.I)):
        focus = state.get('conversation_focus') or {}
        affected = _lot_reference_ids(message,reference)
        if not affected and not reference['has_reference'] and not _match_explicit_bonds_in_text(state,text)[0]:
            affected = set(focus.get('ids') or focus.get('group_ids') or [])
        if affected and any(q['quote_id'] in affected and q.get('status') in ('cancelled','expired','superseded')
                            for q in state['quotes']):
            return True
        if affected and any(i['inquiry_id'] in affected and i.get('source_withdrawn')
                            for i in state['inquiries']):
            return True
    if not source_id or not (_is_pure_ack(text) or spot_sized_action(text) or re.search(
            r'成交|拍板|给我|给你|给您|点|收|拿|要|(?<![a-z])(?:done|tkn|gvn|all)(?![a-z])', text, re.I)):
        return False
    if _amends_deal_volume(text) or _NEW_INQUIRY_VOLUME_RE.search(text) or _reply_deals(state, message):
        return False
    refs = _lot_reference_ids(message, reference)
    order = {key: i for i, key in enumerate(state.get('seen_message_ids', ()))}
    for group in ('quotes', 'inquiries'):
        for item in state[group]:
            if not _lot_is_referenced(item, refs):
                continue
            changed = item.get('terms_changed_message_id')
            if changed and source_id != changed and order.get(source_id, -1) < order.get(changed, len(order)):
                return True
    return False


def _quote_reference_conflict(state, message, reference, text, *, accepting=False):
    """明示的单券报价必须与指定档位相容。多券引用只要求其中有一只相符。"""
    refs = _lot_reference_ids(message, reference)
    if (not refs or not text or '\n' in text
            or (not accepting and (not _EXPLICIT_QUOTE_DIR_RE.search(text) or _LOT_ACTION_RE.search(text)))
            or len(_bond_mention_starts(text, state)) != 1):
        return False
    code, market, name, _ = _extract_new_bond_from_line(text)
    if not (code or name):
        return False
    known = [row['fields'] for group in ('quotes', 'inquiries', 'deals') for row in state[group]
             if _lot_is_referenced(row, refs)]
    for fields in known:
        if market and fields.get('market') and market != fields['market']:
            continue
        if code and fields.get('bond_code') and code != split_code_market(fields['bond_code'])[0]:
            continue
        old = fields.get('bond_name')
        if name and old and _bond_identity_conflict(name, old):
            continue
        if not (name and old) or code and fields.get('bond_code'):
            return False
        if _norm_bond_name_key(name) == _norm_bond_name_key(old) or _bond_name_extension(old, name):
            return False
    return bool(known)


def _reference_bond_keys(state: dict, reference: dict | None) -> set[str]:
    """被引消息涉及的债券键：被引消息链接的询价/报价 + 被引原文里能识别出的已知债券。"""
    if not reference or not reference.get('has_reference'):
        return set()
    bkeys: set[str] = set()
    ids = set(reference.get('linked_ids') or [])
    for inq in state.get('inquiries', []):
        if inq.get('inquiry_id') in ids or ids & set(inq.get('related_quote_ids') or []):
            bkeys.add(_bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name')))
    for q in state.get('quotes', []):
        if q.get('quote_id') in ids:
            bkeys.add(_bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name')))
    for d in state.get('deals', []):
        if d.get('deal_id') in ids or (d.get('inquiry_id') and d.get('inquiry_id') in ids):
            df = d.get('fields') or {}
            if df.get('bond_code') or df.get('bond_name'):
                bkeys.add(_bond_key(df.get('bond_code'), df.get('bond_name')))
    rctx = reference.get('context') if isinstance(reference.get('context'), dict) else None
    if rctx:
        for key in ('inquiries', 'quotes', 'deals'):
            for item in rctx.get(key) or []:
                if not isinstance(item, dict):
                    continue
                if any(item.get(ik) in ids for ik in ('deal_id', 'inquiry_id', 'quote_id')):
                    if_src = item.get('fields') if isinstance(item.get('fields'), dict) else item
                    if if_src.get('bond_code') or if_src.get('bond_name'):
                        bkeys.add(_bond_key(if_src.get('bond_code'), if_src.get('bond_name')))
    text = norm_spot_text(reference.get('text') or '')
    if text:
        ancs, _ = _match_explicit_bonds_in_text(state, text)
        bkeys.update(a['bond_key'] for a in ancs if a.get('bond_key'))
        for ln in text.splitlines():
            code, _, name, _ = _extract_new_bond_from_line(ln)
            if code or name:
                k = _find_anchor_key(state, code, name)
                if k:
                    bkeys.add(k)
    # 债券键在锚点表里可能已从 NAME:xxx 升级为 CODE:xxx，统一映射到锚点主键
    normalized: set[str] = set()
    for k in bkeys:
        anc = (state.get('bond_anchors') or {}).get(k)
        normalized.add(anc['bond_key'] if anc else k)
    return normalized


def _reference_price_for_anchor(reference: dict | None, anchor: dict | None) -> float | None:
    """有引用时尾数的锚点：被引消息里该券的价格（被引原文优先，其次被引消息识别结果）。"""
    if not reference or not anchor:
        return None
    text = norm_spot_text(reference.get('text') or '')
    aliases = sorted(
        {a for a in (anchor.get('aliases') or _build_bond_aliases(anchor.get('bond_name'), anchor.get('bond_code'), anchor.get('market'))) if isinstance(a, str) and len(a) >= 2}
        | ({str(anchor['bond_code'])} if anchor.get('bond_code') else set()),
        key=len,
        reverse=True,
    )
    if text and aliases:
        for ln in text.splitlines():
            hit = next((al for al in aliases if al in ln), None)
            if hit is None:
                continue
            work, _meta = _mask_quote_metadata(ln)
            work = SETTLEMENT_TOKEN_RE.sub(' ', work)
            work = TENOR_TOKEN_RE.sub(' ', work)
            work = BOND_CODE_FULL_RE.sub(' ', work)
            for al in aliases:
                work = work.replace(al, ' ')
            for m in re.finditer(r'(?<![0-9.])(\d+\.\d+)(?![0-9])', work):
                val = float(m.group(1))
                if 0.3 <= val <= 15.0:
                    return val
    rctx = reference.get('context') if isinstance(reference.get('context'), dict) else None
    if rctx:
        akey = anchor.get('bond_key')
        for key, fields in (('inquiries', ('yield_pct', 'counter_yield_pct')), ('quotes', ('ofr_yield_pct', 'bid_yield_pct')), ('deals', ('yield_pct',))):
            for item in rctx.get(key) or []:
                if not isinstance(item, dict):
                    continue
                item_f = item.get('fields') if isinstance(item.get('fields'), dict) else item
                if _bond_key(item_f.get('bond_code'), item_f.get('bond_name')) != akey and not (
                    item_f.get('bond_name') and item_f.get('bond_name') == anchor.get('bond_name')
                ):
                    continue
                for fk in fields:
                    if isinstance(item_f.get(fk), (int, float)) and 0.3 <= float(item_f[fk]) <= 15.0:
                        return float(item_f[fk])
    return None


def _parse_fuzzy_inquiry_utterance(line: str, direction: str) -> dict | None:
    """识别不指定具体单券的品种/期限/评级宽口径模糊询盘（如 '二永有什么ofr吗'、'3Y内城投有啥推荐'、'有AAA存单出吗'）。"""
    s = line.strip()
    if not s or len(s) > 64:
        return None
    # 排除包含具体 6~9 位券码或明确单券简称的句子
    if re.search(r'\d{6,9}', s):
        return None
    matched_cat = None
    matched_cat_raw = None
    for kw, norm_cat in FUZZY_CATEGORY_ALIASES:
        if re.search(re.escape(kw), s, re.I):
            matched_cat = norm_cat
            matched_cat_raw = kw
            break
    has_broad_ask = bool(
        re.search(
            r'(?:有什么|有啥|有没有|哪只|哪些)\s*(?:ofr|offer|bid|出|收|好券|券|推荐|盘口)?'
            r'|(?:推点|推荐点|发点|看看有什么|有推荐的|求推)'
            r'|(?:有\s*(?:ofr|offer|bid|出)\s*[吗么?？])',
            s,
            re.I,
        )
    )
    if not has_broad_ask:
        return None
    # 若无品种词，必须是明确的宽泛寻券句式（如 "有什么ofr吗"、"有什么好券推荐吗"），不能误伤 "这个有出吗" / "27有出吗"
    if matched_cat is None:
        if re.search(r'这个|这只|那只|上面|刚才|\d', s):
            return None
        if not re.search(r'(?:有什么|有啥)\s*(?:ofr|offer|bid|好券|推荐)|推点(?:好券|券|ofr)', s, re.I):
            return None
        matched_cat = 'ALL'
        matched_cat_raw = '全品种'

    seeking_side = 'bid' if re.search(r'有(?:什么|啥)?\s*bid|收什么', s, re.I) else 'ofr'
    is_sent = (direction == 'sent')
    if is_sent:
        our_dir = 'bid' if seeking_side == 'ofr' else 'ofr'
    else:
        our_dir = 'ofr' if seeking_side == 'ofr' else 'bid'
    tenor_m = re.search(r'(\d+(?:\.\d+)?\s*[YDM年天](?:以?内|左右|以上|以下)?)', s, re.I)
    rating_m = re.search(r'(AAA|AA\+|AA-|AA)', s, re.I)
    return {
        'category': matched_cat,
        'category_raw': matched_cat_raw,
        'seeking_side': seeking_side,
        'our_direction': our_dir,
        'our_direction_cn': '买入(收券/Bid)' if our_dir == 'bid' else '卖出(出券/Ofr)',
        'tenor_filter': tenor_m.group(1).replace(' ', '') if tenor_m else None,
        'rating_filter': rating_m.group(1).upper() if rating_m else None,
        'query_text': s,
    }


def _short_neutral_reply(state, source):
    """只允许极短的无业务信息插话。疑问、数量、撤回、等待和另起话题均切断续价。"""
    text = _strip_confirm_decor(_ack_core(source['raw_text']))
    if not re.fullmatch(r'[\u4e00-\u9fff]{1,3}', text):
        return False
    return not (
        ACK_CTX_NEGATION_RE.search(text) or QUESTION_MARKER_RE.search(text)
        or CONDITIONAL_RE.search(text) or _source_bond_keys(state, source['message_id'], source)
        or re.search(r'等|稍|改|问|换|取消|走了|另|停|明天|待|回头|再说|完|光|剩|余|无|否|过期|结束|算了'
                     r'|吗|么|呢|几|多|少|何|谁|怎么|为何|请|查|文件|开会|电话|发错|错了'
                     r'|钱|资|金|回购|拆借|票|存单|成交|券|价|量|利率|交易|挂|卖|买|出|拿|收|退|盘|户|仓'
                     r'|有|缓|休|假|忙|事|吃|差|病|会|联系|发|说|话|客户|同事|转|能否|可还|稍后', text)
    )


def _availability_anchor(state, message, inquiry, anchor, refs):
    """询问某价是否有券，发言人要买。只取该笔仍有效的价格，转发本身不授权承量。"""
    if message.get('conversation_type') == 'group' or message.get('source_text_complete') is False:
        return None
    sent = message.get('message_direction') == 'sent'
    side = 'bid' if sent else 'ofr'
    if inquiry:
        f = inquiry['fields']
        if (_is_focus_closed(state, inquiry) or not _inquiry_on_message_day(state, inquiry, message)
                or inquiry.get('status') not in ('inquiring', 'negotiating')
                or not (f.get('bond_code') or f.get('bond_name'))
                or f.get('our_direction') not in (None, side) and f.get('our_direction_source') != 'default_bid'
                or not sent and inquiry.get('counterparty_sender_id') not in (None, message.get('sender_id'))):
            return None
    source_id = (anchor or {}).get('mention_source')
    if source_id:
        source = state['sources'].get(source_id) or {}
        if not _same_recent_dialog(source, message, allow_undated=True):
            return None
        quote = _mentioned_terms(state, anchor) or {}
    elif inquiry:
        candidates = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)
                      and (not refs or _lot_is_referenced(i, refs))]
        if len(candidates) != 1:
            return None
        return f.get('counter_yield_pct' if sent else 'yield_pct') or f.get('yield_pct' if sent else 'counter_yield_pct')
    elif anchor and anchor.get('last_quote_id'):
        active = [q for q in state['quotes'] if q.get('status') == 'active' and (not refs or _lot_is_referenced(q, refs))]
        if (len(active) != 1 or active[0]['quote_id'] != anchor['last_quote_id']
                or active[0]['quote_id'] in _closed_quote_ids(state)):
            return None
        quote = active[0]['fields']
    else:
        return None
    leg = (quote.get('market_prices') or {}).get('ofr') or {}
    if not leg.get('risk') and leg.get('kind') in (None, 'Y'):
        return quote.get('ofr_yield_pct')
    return None


def _priced_mention_volume(state, message, anchor, terms, direction, price):
    """本方紧接转发，同价明确指这一只要，唯一可用卖量只进入新询价。"""
    if (direction not in (None, 'bid') or price is None or message.get('conversation_type') == 'group'
            or message.get('source_text_complete') is False or terms.get('quote_side') != 'bilateral'
            or terms.get('side_source') != 'structure' or terms.get('bid_volume_wan')
            or terms.get('volume_lots') or (terms.get('ofr_volume_wan') or 0) <= 0
            or not _num_close(terms.get('ofr_yield_pct'), price)):
        return None
    leg = (terms.get('market_prices') or {}).get('ofr') or {}
    source_id = anchor['mention_source']
    source = state['sources'].get(source_id) or {}
    if (leg.get('risk') or leg.get('kind') not in (None, 'Y')
            or state['seen_message_ids'][-2:-1] != [source_id] or not source.get('bond_info_only')
            or source.get('source_text_complete') is False or not _same_recent_dialog(source, message)
            or len((state.get('focus_bond_info') or {}).get('bonds') or []) != 1):
        return None
    text = re.sub(r'[ \t　]+', '', message['raw_text'])
    # 限定为完整的单数指代、点价和主动承接。不能从询问、第三方转述或附加条件中截一段。
    willingness = r'(?:我方|我)?(?:也|还|再|就)?(?:可以|能|可|愿意|想)?'
    action = re.fullmatch(
        r'(?:我方|我)?(?:这|那)(?:个|只|支|张|笔|单|档)(?:债券|债|券)?'
        + willingness + r'(?:按|在|照|以)?(\d{2,4}|\d{1,2}\.\d+%?)'
        + willingness + r'(?:直接|确定|全)?(?:要|点|拿|收)[!！。~～]*', text)
    if not action or _our_deal_word_direction(text) != 'bid':
        return None
    token = action[1]
    quoted = float(token.rstrip('%')) if '.' in token else resolve_shorthand_yield(token, price)
    return terms['ofr_volume_wan'] if _num_close(quoted, price) else None


def _complete_order_name(state, message, reference, text):
    """更换标的不能搬移原报价。仅补齐同券在谈记录，其他情况由调用方拦停待核。"""
    change = _BOND_IDENTITY_CHANGE.match(text)
    evidence = _single_name_evidence(text[change.end():] if change else text)
    if not change and not (evidence and message.get('message_direction') == 'sent'
                           and (reference.get('has_reference') or message.get('target_quote_id'))):
        return None
    if (message.get('conversation_type') == 'group' or reference.get('diverged')
            or _reply_deals(state, message)):
        return False
    refs = _lot_reference_ids(message, reference)
    candidates = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)
                  and _inquiry_on_message_day(state, i, message)
                  and (not (reference.get('has_reference') or refs) or _lot_is_referenced(i, refs))]
    if not evidence or len(candidates) != 1 or CONDITIONAL_RE.search(text) or _AMEND_REFUSAL.search(text):
        return False
    order = candidates[0]
    f = order['fields']
    code, market, name = (evidence[k] for k in ('bond_code', 'market', 'bond_name'))
    old = f.get('bond_name')
    same_code = code and code == f.get('bond_code')
    if ((code and f.get('bond_code') and not same_code)
            or (market and f.get('market') and market != f['market'])
            or _bond_identity_conflict(old, name)
            or not ((same_code and not old) or _bond_name_extension(old, name)
                    or (code and old == name)
                    or (not old and change and '补' in change[0]))):
        return False
    mid = message['message_id']
    f.update(bond_name=name, bond_code=code or f.get('bond_code'), market=market or f.get('market'))
    order['name_source_message_id'] = mid
    order.setdefault('source_message_ids', []).append(mid)
    _link_message_entity(state, mid, order['inquiry_id'])
    _upsert_bond_anchor(state, bond_code=f['bond_code'], market=f['market'], bond_name=name,
                        inquiry_id=order['inquiry_id'], message_id=mid)
    return order


def _complete_counter_bond(state, message, reference, evidence):
    """同一发言方紧随唯一标的补名，保留原报价时间、原价量及旧消息快照。"""
    recent = state['seen_message_ids'][:-1]
    if not recent or message.get('conversation_type') == 'group':
        return None, []
    previous = state['sources'].get(recent[-1]) or {}
    if (previous.get('withdrawn') or previous.get('message_direction') != 'received'
            or previous.get('sender_id') != message.get('sender_id')
            or _business_date(previous) != _business_date(message)):
        return None, []
    rows = [q for q in state['quotes'] if q.get('updated_message_id') == recent[-1]
            and q.get('message_direction') == 'received' and q.get('sender_id') == message.get('sender_id')]
    if len(rows) != 1:
        return None, []
    quote = rows[0]
    qid, fields = quote['quote_id'], quote['fields']
    refs = _lot_reference_ids(message, reference)
    if (quote.get('status') != 'active' or qid in _closed_quote_ids(state)
            or ((reference.get('has_reference') or refs) and qid not in refs)):
        return None, []
    code = evidence['bond_code'] or fields.get('bond_code')
    market = evidence['market'] or fields.get('market')
    name, old = evidence['bond_name'], fields.get('bond_name')
    same_code = bool(code and code == fields.get('bond_code') == evidence['bond_code'])
    if ((code and fields.get('bond_code') and code != fields['bond_code'])
            or (market and fields.get('market') and market != fields['market'])
            or _bond_identity_conflict(old, name) or old == name
            or not (_bond_name_extension(old, name) or same_code or evidence['corrected'])):
        return None, []
    old_key = _field_anchor_key(state, fields)
    new_key = _find_anchor_key(state, code, name, market)
    anchor = state['bond_anchors'].get(old_key)
    if not anchor or anchor.get('last_quote_id') != qid or new_key not in (None, old_key):
        return None, []
    linked = [i for i in state['inquiries'] if qid in i.get('related_quote_ids', ())
              and _matches_anchor(i, anchor) and not _is_focus_closed(state, i)]
    if len(linked) > 1:
        return None, []
    mid = message['message_id']
    if old_key.startswith('NAME:'):
        del state['bond_anchors'][old_key]
        anchor['bond_key'] = _bond_key(code, name)
        state['bond_anchors'][anchor['bond_key']] = anchor
    anchor.update(bond_code=code, market=market, bond_name=name,
                  category=classify_bond_category(name, code), aliases=_build_bond_aliases(name, code, market))
    for row in [quote, *linked]:
        row['fields'].update(bond_name=name, bond_code=code, market=market)
        row['name_source_message_id'] = mid
        row.setdefault('source_message_ids', []).append(mid)
        _link_message_entity(state, mid, row.get('inquiry_id') or qid)
    return quote, linked


def _reply_deals(state: dict, message: dict) -> list[dict]:
    """只能通过被引成交本身或它的确认链定位，父询价不授予修改成交的权限。"""
    ref = _build_reference_context(state, message)
    mid = ref['ref_message_id']
    if ref['diverged']:
        return []
    explicit = message.get('target_quote_id')
    if not mid:
        target = _deal_by_id(state, explicit)
        return [target] if target and _deal_on_message_day(state, target, message) else []
    linked = ref.get('linked_ids') or ()
    matches = [
        d for d in state.get('deals', ())
        if d['deal_id'] in linked or d.get('source_message_id') == mid
        or any(c.get('message_id') == mid for c in _deal_chain(d))
    ]
    # 只允许完整消息引用跨日。被引消息本身必须唯一指向成交，不能靠编号二次猜测。
    if len(matches) > 1 and any(not _deal_on_message_day(state, d, message) for d in matches):
        return []
    # 不能先删除已经撤销的分笔，让原本不唯一的消息引用看起来唯一。
    chosen = [d for d in matches if not explicit or explicit == d['deal_id']]
    return [] if any(d.get('status') in ('withdrawn', 'cancelled', 'allocated') for d in chosen) else chosen


def _reply_targets_deal(state: dict, message: dict) -> dict | None:
    deals = _reply_deals(state, message)
    return deals[0] if len(deals) == 1 else None


def _document_request(clause: str) -> bool:
    """传递文件和资料的动作不构成债券买卖，明确另报交易要素的分句单独处理。"""
    return bool(
        _DOCUMENT_OBJECT_RE.search(clause) and re.search(r'给|拿|收|要(?!素)|发|转|寄|递|传|送', clause)
        and not re.search(r'改|更正|变更|撤|取消|作废|净价|全价|收益率|\d[%万亿]|\d\.\d|bid|ofr|done|tkn|gvn', clause, re.I)
    )


def _ack_trade_intent(text: str) -> bool:
    """交易动作须有交易语义。准备办理、转交资料等过程性话语不能让下一句应答拍板。"""
    for clause in re.split(r'[，,。；;！!\n]+', text):
        ask = re.search(r'[?？]', clause)
        if ask and _is_consider_request(clause[ask.end():]):
            clause = clause[:ask.end()]
        clause = re.sub(r'\s*(?:老板|老师|经理|师傅|领导|老哥|大哥|大姐|哥|姐|总|亲)[呀啊哈?？\s]*$', '', clause)
        process = _ACK_PROCESS_RE.search(clause)
        for action in ACK_CTX_DEAL_INTENT_RE.finditer(clause):
            if process and action[0].lower() not in ('done', 'tkn', 'taken', 'gvn', 'given'):
                continue
            # “要、拿”也会引出办理动作。不能因为交易方向词后跟产品或账户就否定真实意向。
            if action[0] in ('要', '拿') and _ACK_TASK_AFTER_MODAL.match(clause, action.end()):
                continue
            return True
    return False


def _ack_core(text: str) -> str:
    s = strip_broker_decor(strip_placeholder_noise(norm_spot_text(text or ''))).strip()
    return s


def _strip_emoji_tokens(s: str) -> str:
    """去掉图片/表情占位（[/pic/..]、[/face/..]、微信文字表情 [微笑]）。"""
    s = re.sub(r'\[/(?:face|pic)/[^\]]+\]', '', s or '')
    return re.sub(r'\[[\u4e00-\u9fffA-Za-z]{1,8}\]', '', s)


def _is_pure_ack(text: str) -> bool:
    """只由确认词和装饰组成、不带价量券的短句（好/好的/OK/1/11/嗯/行/可以/收到/没问题 …）。"""
    s = _ack_core(text)
    if not s or '\n' in s.strip():
        return False
    s = _strip_emoji_tokens(s).strip()
    # 先按长度粗筛：尾部语气词剥离是逐位置回溯，超长串（如上千个「啊」后跟一个非装饰字）会退化成平方级。
    if len(s) > 96:
        return False
    s = re.sub(r'[呀啊哈哦喔嘛呢啦哇咯]+(?=[\s,，、.。!！~～]*$)', '', s).strip()
    if not s or len(s) > 48:
        return False
    # 超过 6 个连续 1 视为数字串/编号而非应答语，先折叠重复字符彻底消除嵌套量词 ReDoS
    if re.search(r'1{7,}', s):
        return False
    folded = re.sub(r'嗯+', '嗯', s)
    folded = re.sub(r'(?<![A-Za-z0-9])1{2,6}(?![A-Za-z0-9])', '1', folded)
    folded = re.sub(r'(?i)(?<![A-Za-z0-9])o+k+(?=[\s,，、.。!！~～的啦咯]|$)', 'ok', folded)
    return bool(PURE_ACK_RE.fullmatch(folded))


def _is_partial_element_ack(text: str) -> bool:
    """整条消息是单要素应答（价格OK、价可以、量没问题、这个价可以…）。中介名、表情、标点、语气词视为装饰。"""
    s = _ack_core(text)
    if not s or '\n' in s.strip():
        return False
    s = _strip_emoji_tokens(s)
    if len(s) > 96:
        return False
    s = re.sub(r'[\s,，、.。!！~～]+', '', s)
    s = re.sub(r'[呀啊哈哦喔嘛呢啦哇咯]+$', '', s)
    return bool(s) and bool(PARTIAL_ELEMENT_ACK_RE.fullmatch(s))


def _is_decor_only(text: str) -> bool:
    s = _ack_core(text)
    s = _strip_emoji_tokens(s)
    return not re.search(r'[0-9A-Za-z\u4e00-\u9fff]', s)


def _our_deal_word_direction(ln: str) -> str | None:
    """我方成交用语隐含的我方方向：只命中卖出词→ofr，只命中买入词→bid，都不命中或都命中→None。"""
    s = ln or ''
    sell = bool(OUR_SELL_DEAL_WORD_RE.search(s))
    buy = bool(OUR_BUY_DEAL_WORD_RE.search(s))
    if sell and not buy:
        return 'ofr'
    if buy and not sell:
        return 'bid'
    return None


def _remember_direction_conflict(state: dict, mid) -> None:
    """记下触发方向矛盾的消息：它不是有效的成交意向，其后的应答语不能再按它拍板。"""
    lst = state.setdefault('direction_conflict_message_ids', [])
    if str(mid) not in lst:
        lst.append(str(mid))
    del lst[:-30]


def _flag_our_direction_conflict(issues, gate_reasons, intents, target_inquiry_ids, attribution_records, rep, *, mid, inq, our_direction, implied, ln, lvl, state=None) -> None:
    if state is not None:
        _remember_direction_conflict(state, mid)
    issues.append({
        'message_id': mid,
        'code': 'OUR_DIRECTION_CONFLICT',
        'inquiry_id': inq['inquiry_id'],
        'our_direction': our_direction,
        'our_implied_direction': implied,
    })
    gate_reasons.append('OUR_DIRECTION_CONFLICT')
    if rep is not None:
        rep.gate('OUR_DIRECTION_CONFLICT', speech_act='HOLD_CHAT')
    if 'ACK' not in intents:
        intents.append('ACK')
    target_inquiry_ids.append(inq['inquiry_id'])
    attribution_records.append((lvl, f"我方「{(ln or '')[:12]}」隐含的方向 {implied} 与我方已定方向 {our_direction} 矛盾：不翻转、不拍板，记风险"))


def _recent_context_source(state: dict, current_mid: str) -> dict | None:
    """最近上文：本句之前最近一条有内容的消息（任一方）。跳过空消息、纯装饰、纯应答语、请对方考虑类透明语与纯点券名。"""
    for s_mid, src in reversed(list((state.get('sources') or {}).items())):
        if str(s_mid) == str(current_mid):
            continue
        if src.get('ignored_reason'):
            return None
        raw = str((src or {}).get('raw_text') or '')
        if (not raw.strip() or _is_decor_only(raw) or _is_pure_ack(raw)
                or src.get('reference_price_only') or _is_consider_request(raw)
                or _bond_only_keys(state, raw) is not None):
            continue
        return src
    return None


def _classify_ack_context(
    state: dict,
    src: dict | None,
    *,
    designated: set[str] | None = None,
) -> tuple[str, str, str | None]:
    """最近上文分类器。返回 (类别, 理由, 修改目标 id)。

    判定顺序：
      1. 无上文 → OTHER
      2. 撤回消息（[withdraw msg]）→ OTHER
      3. 正式成交单（解析出成交明细）→ DEAL_DONE（成交已入账，应答只是知悉，不再拍板）
      4. 确定性修改且未被否定 → MODIFY（目标唯一时确认修改；不唯一时降为 OTHER）
      5. 否定/撤回/条件句 → OTHER
      6. 成交意向（含疑问式意向提议）→ DEAL_INTENT
      7. 其他（委托/过程性、纯行情、闲聊）→ OTHER
    """
    if not src:
        return 'OTHER', '无最近上文', None
    if src.get('observed_market'):
        return 'OTHER', '上文为市场价格转述', None
    if src.get('priced_take_request'):
        return 'DEAL_INTENT', '对手提出带价点券请求', src['priced_take_request'].get('inquiry_id')
    if src.get('bond_info_only'):
        return 'OTHER', '上文只提供债券身份', None
    raw = norm_spot_text(str(src.get('raw_text') or ''))
    if src.get('invalid_terms'):
        return 'OTHER', '上文的交易要素尚未核实', None
    if raw.lstrip().startswith('[withdraw msg]'):
        return 'OTHER', '上文是撤回消息', None
    if str(src.get('message_id')) in set(state.get('direction_conflict_message_ids') or []):
        return 'OTHER', '上文成交用语与已定方向矛盾（未拍板）', None
    core = _ack_core(raw)
    linked = list((state.get('message_quote_links') or {}).get(str(src.get('message_id')), []) or [])
    if '_ack_clause_targets' in src:
        linked = [k for k in linked if k in src['_ack_clause_targets']]
    linked_inqs = list(dict.fromkeys(x for x in linked if str(x).startswith('si-')))
    if designated:
        # 指定标的时只认该券的询价：哪怕上文只关联一张询价也要核对券身份；核对后为空就没有上下文询价，不回退原列表。
        narrowed_inqs = []
        for x in linked_inqs:
            inq_obj = _inquiry_by_id(state, x)
            if inq_obj is not None:
                inf = inq_obj.get('fields') or {}
                if _bond_identity_keys(inf.get('bond_code'), inf.get('bond_name')) & designated:
                    narrowed_inqs.append(x)
        linked_inqs = narrowed_inqs
    ctx_inq_id = linked_inqs[0] if len(linked_inqs) == 1 else None
    if designated and not ctx_inq_id and not linked:
        # 上文未写入 message_quote_links（如纯问句「25国开01 还要吗」），按指定标的在活跃询价中找唯一匹配
        active_for_designated = [
            i['inquiry_id'] for i in _active_inquiries(state)
            if _bond_identity_keys((i.get('fields') or {}).get('bond_code'), (i.get('fields') or {}).get('bond_name')) & designated
        ]
        if len(active_for_designated) == 1:
            ctx_inq_id = active_for_designated[0]
    if src.get('reported_yield_pct') is not None or parse_deal_tickets(
        core,
        message_direction=src.get('message_direction'),
        identity_profile=extract_identity_profile(state=state),
        **_ticket_institutions(src),
    )[0]:
        return 'DEAL_DONE', '上文是正式成交单', None
    q_free = re.sub(r'(\S)不\1', r'\1', core)
    negated = bool(ACK_CTX_NEGATION_RE.search(q_free)) or bool(CONDITIONAL_RE.search(core))
    if ACK_CTX_MODIFY_RE.search(core) and not negated:
        targets = [x for x in linked if str(x).startswith(('si-', 'bd-', 'sd-'))]
        if designated:
            narrowed_targets = []
            for x in targets:
                ent = _inquiry_by_id(state, x) if str(x).startswith('si-') else _deal_by_id(state, x)
                if ent is not None:
                    ef = ent.get('fields') or {}
                    if _bond_identity_keys(ef.get('bond_code'), ef.get('bond_name')) & designated:
                        narrowed_targets.append(x)
            targets = narrowed_targets
        if len(set(targets)) == 1:
            return 'MODIFY', f"上文是确定性修改：{core[:30]}", targets[0]
        return 'OTHER', f"上文修改目标不唯一：{core[:30]}", None
    if negated:
        return 'OTHER', f"上文是否定/撤回/条件句：{core[:30]}", None
    # 新一轮退价报量的“出”描述报盘方向。没有另一方议价证据，简单应答不能将其拍板。
    if (re.search(r'(?:退|让)(?:到|至)?\s*\d+(?:\.\d+)?\s*(?:再|继续)?\s*(?:出|收)\s*\d',core)
            and not _proposal_answers_open_offer(state,src,ctx_inq_id)
            and not re.search(r'成交|done|tkn|gvn|给你|给我|我点|我拿',core,re.I)):
        return 'OTHER','上文是新的报盘，尚无对侧承接依据',None
    if (_AT_TRADE_OFFER.search(core) and ctx_inq_id
            and _proposal_answers_open_offer(state, src, ctx_inq_id)):
        return 'DEAL_INTENT', '以成交价明确报卖的议价提议', ctx_inq_id
    if MARKET_TRADE_REF_RE.search(core) and not re.search(r'点|要|拿|给你|给我|tkn|gvn', core, re.I):
        return 'OTHER', f"上文是市场成交参考：{core[:30]}", None
    if _ack_trade_intent(core):
        if designated and not ctx_inq_id:
            return 'OTHER', f"指定标的在该上文无唯一询价目标：{core[:30]}", None
        return 'DEAL_INTENT', f"上文是成交意向：{core[:30]}", ctx_inq_id
    if _is_negotiation_proposal(core) and _proposal_answers_open_offer(state, src, ctx_inq_id):
        return 'DEAL_INTENT', f"上文是议价提议（报价/报量）：{core[:30]}", ctx_inq_id
    return 'OTHER', f"上文无成交意向/确定性修改：{core[:30]}", None


def _is_negotiation_proposal(core: str) -> bool:
    """议价提议：一方报出确定的价或量（「1.78 7000」「79也行」「2.71 2000」「给 1500w」），对其应答即接受。
    不含：纯行情/格式化盘口（期限、斜杠双边、估值票面等元数据）、多行批量、疑问句。"""
    s = _DURATION_RE.sub(' ', _strip_emoji_tokens(core or '')).strip()
    if not s or '\n' in s or QUESTION_MARKER_RE.search(s):
        return False
    if TENOR_TOKEN_RE.search(s) or re.search(r'/|中债|中证|估值|票面|久期|发行|余额|到期日|行权日', s):
        return False
    # 券码、券名里的数字不是报价报量（如只点名「25光创K1」）
    s = re.sub(r'(?<![0-9])\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?(?![0-9])', ' ', s, flags=re.I)
    s = NEW_BOND_NAME_RE.sub(' ', s)
    # 产品户名里的编号（「西藏111」「中诚信托配置3号」）也不是报价报量
    s = ACCOUNT_KEYWORDS_RE.sub(' ', s)
    return bool(re.search(
        r'(?<![0-9.])\d\.\d{1,4}(?![0-9])'
        r'|(?<![0-9.])\d{2,4}(?![0-9.%])'
        r'|(?<![0-9.])\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿|万)(?![A-Za-z])',
        s,
        re.I,
    ))


def _proposal_answers_open_offer(state: dict, src: dict | None, ctx_inq_id: str | None) -> bool:
    """议价提议只在「对方已有报价或报量」的在谈询价上才算可被应答接受的还价；
    首次挂出的询价（如「78 bid」，对手还没报过价）被回「收到」只是知悉。"""
    inq = _inquiry_by_id(state, ctx_inq_id) if ctx_inq_id else None
    if inq is None:
        return False
    f = inq.get('fields') or {}
    if (src or {}).get('message_direction') == 'received':
        return f.get('yield_pct') is not None or f.get('volume_wan') is not None
    return f.get('counter_yield_pct') is not None or f.get('counter_volume_wan') is not None


def _is_consider_request(text: str) -> bool:
    s = _strip_emoji_tokens(_ack_core(text))
    s = re.sub(r'[\s,，、.。!！~～?？]+', '', s)
    return bool(s) and bool(ACK_CTX_CONSIDER_RE.fullmatch(s))


def _bond_identity_keys(code: str | None, name: str | None) -> set[str]:
    keys = set()
    if code:
        keys.add(_bond_key(code, None))
    if name:
        keys.add(_bond_key(None, name))
    return keys


def _bond_only_keys(state: dict, text: str) -> set[str] | None:
    """整条消息只有券名或券码（可带装饰/中介名）时返回该券的身份键集合，否则返回 None。"""
    s = _strip_emoji_tokens(_ack_core(text)).strip()
    if not s or '\n' in s:
        return None
    keys: set[str] = set()
    chars = list(s)
    ancs, spans = _match_explicit_bonds_in_text(state, s)
    for a in ancs:
        keys |= _bond_identity_keys(a.get('bond_code'), a.get('bond_name'))
    code, _mkt, name, nspans = _extract_new_bond_from_line(s)
    keys |= _bond_identity_keys(code, name)
    for a, b in [*spans, *nspans]:
        for k in range(max(0, a), min(len(chars), b)):
            chars[k] = ' '
    rest = re.sub(r'\(\s*(?:\.(?:SH|SZ|IB|BJ))?\s*\)|\.(?:SH|SZ|IB|BJ)', ' ', ''.join(chars), flags=re.I)
    if not keys or re.search(r'[0-9A-Za-z\u4e00-\u9fff]', rest):
        return None
    return keys


def _mentioned_bond_keys(state: dict, text: str) -> set[str]:
    """只取本行点名的券，不引入同一消息其他行关联的询价。"""
    raw = _ack_core(text)
    code, _, name, _ = _extract_new_bond_from_line(raw)
    keys = _bond_identity_keys(code, name)
    anchors, _ = _match_explicit_bonds_in_text(state, raw)
    for anchor in anchors:
        keys |= _bond_identity_keys(anchor.get('bond_code'), anchor.get('bond_name'))
    return keys


def _source_bond_keys(state: dict, mid: str, src: dict) -> set[str]:
    """一条历史消息涉及的券：它关联的询价/行情，加上原文里点名的券。"""
    keys = _mentioned_bond_keys(state, str((src or {}).get('raw_text') or ''))
    linked = set(str(x) for x in ((state.get('message_quote_links') or {}).get(str(mid), []) or []))
    if linked:
        for ent in [*(state.get('inquiries') or []), *(state.get('quotes') or [])]:
            if str(ent.get('inquiry_id') or ent.get('quote_id')) in linked:
                f = ent.get('fields') or {}
                keys |= _bond_identity_keys(f.get('bond_code'), f.get('bond_name'))
    return keys


def _resolve_ack_context_with_source(state: dict, current_mid: str) -> tuple[str, str, str | None, dict | None]:
    """按最近上文裁定应答语含义，同时返回命中的上文 source 记录以便检查发言方方向。"""
    designated: set[str] | None = None
    designated_scan = 0
    for s_mid, src in reversed(list((state.get('sources') or {}).items())):
        if str(s_mid) == str(current_mid):
            continue
        if src.get('ignored_reason'):
            return 'OTHER', '无可承接的上文', None, src
        raw = str((src or {}).get('raw_text') or '')
        clauses = src.get('clause_links')
        if clauses:
            # 引用整条仍能看见所有动作。普通应答只承接末句，不允许第一句的动词给第二句授权。
            tail = clauses[-1]
            low, high = tail.get('start'), tail.get('end')
            if (tail.get('status')=='review' or type(low) is not int or type(high) is not int
                    or not 0 <= low < high <= len(raw)):
                return 'OTHER', '上文末句未能核实', None, src
            raw = raw[low:high]
            src = dict(src,raw_text=raw,_ack_clause_targets=tail.get('target_ids') or [])
            if tail.get('action') in ('keep','cancel','ticket'):
                return 'OTHER', '上文末句没有待接受的提议', None, src
        if not raw.strip() or _is_decor_only(raw) or _is_pure_ack(raw):
            continue
        if _is_consider_request(raw):
            continue
        bkeys = _bond_only_keys(state, raw)
        if bkeys is not None:
            if designated is None:
                designated = bkeys
            continue
        if designated is not None:
            designated_scan += 1
            if designated_scan > 15:
                break
            if not (_source_bond_keys(state, s_mid, src) & designated):
                continue
            kind, why, tgt = _classify_ack_context(state, src, designated=designated)
            if kind in ('DEAL_INTENT', 'MODIFY'):
                return kind, f"指定标的回溯到该券最近提议，{why}", tgt, src
            return 'OTHER', f"指定标的最近一次上文不是有效提议：{why}", None, src
        kind, why, tgt = _classify_ack_context(state, src)
        return kind, why, tgt, src
    if designated is not None:
        return 'OTHER', '指定标的无有效提议', None, None
    return 'OTHER', '无最近上文', None, None


def _resolve_ack_context(state: dict, current_mid: str) -> tuple[str, str, str | None]:
    """按最近上文裁定应答语含义。找上文时跳过：空消息、纯装饰、纯应答语，以及两类透明消息：
    (1) 请对方考虑上一条提议的话（你看看/你考虑下…）：继续回溯到被请考虑的提议；
    (2) 只有券名/券码的消息：视为指定标的，回溯到该券最近一次有效提议（成交意向或确定性修改），该券无提议时按 OTHER。"""
    return _resolve_ack_context_with_source(state, current_mid)[:3]


def _resolve_pure_ack_with_source(state: dict, message: dict) -> tuple[str, str, str | None, dict | None] | None:
    """整条消息是纯应答语时，按最近上文裁定其含义并附带命中上文；提议方自己应答 DEAL_INTENT 一律拒绝（RULE-P1-4）。"""
    if not _is_pure_ack(str(message.get('raw_text') or '')):
        return None
    kind, why, tgt, src = _resolve_ack_context_with_source(state, str(message.get('message_id')))
    cur_dir = message.get('message_direction')
    if (
        kind == 'DEAL_INTENT'
        and isinstance(src, dict)
        and src.get('message_direction') in ('sent', 'received')
        and cur_dir in ('sent', 'received')
        and src.get('message_direction') == cur_dir
    ):
        return 'OTHER', '提议方自己应答不算确认（RULE-P1-4）', None, src
    return kind, why, tgt, src


def _resolve_pure_ack(state: dict, message: dict) -> tuple[str, str, str | None] | None:
    """整条消息是纯应答语时，按最近上文裁定其含义；否则返回 None（走正常解析）。"""
    res = _resolve_pure_ack_with_source(state, message)
    return res[:3] if res is not None else None


def _classify_speech_act(ln: str, is_sent: bool) -> tuple[str | None, str | None, float | None]:
    """R7: 言语行为分类（PURE_CONFIRM B1~B5/BROKER_HIT、STAND_FIRM、CONDITIONAL、NEGATION、HOLD_CHAT）。"""
    core = _strip_confirm_decor(ln)
    if not core:
        return None, None, None
    if CONDITIONAL_RE.search(core):
        return 'CONDITIONAL', None, None
    if HOLD_FIRM_RE.search(core) and not re.search(r'\d', core):
        return 'STAND_FIRM', None, None
    if (
        CONFIRM_NEGATION_GUARD_RE.search(core)
        and not re.search(r'\d', core)
        and not (is_sent and (AVAILABILITY_ASK_RE.search(core) or _parse_fuzzy_inquiry_utterance(core, 'sent') is not None))
    ):
        return 'NEGATION', None, None
    m_done = ORAL_DONE_RE.fullmatch(core)
    if m_done:
        v_tok = m_done.group(1) or m_done.group(2)
        v_val = parse_volume_expr(v_tok)[0] if v_tok else None
        if v_tok and v_val is None and not re.search(r'[A-Za-z万亿元+,]', v_tok):
            return None, None, None
        return 'PURE_CONFIRM', 'B5', v_val
    if not is_sent:
        m_bh = BROKER_HIT_RE.fullmatch(core)
        if m_bh:
            return 'PURE_CONFIRM', 'BROKER_HIT', parse_single_volume(m_bh.group(1))
    if is_sent and OUR_TAKE_BID_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B1', None
    if is_sent and (core == '给' or OUR_HIT_OFR_CONFIRM_RE.fullmatch(core)):
        return 'PURE_CONFIRM', 'B2', None
    if not is_sent and (core == '要' or COUNTER_TKN_CONFIRM_RE.fullmatch(core)):
        return 'PURE_CONFIRM', 'B3_TKN', None
    if not is_sent and (core == '给' or COUNTER_GVN_CONFIRM_RE.fullmatch(core)):
        return 'PURE_CONFIRM', 'B3_GVN', None
    if not is_sent and COUNTER_EXEC_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B3', None
    if CONTEXTUAL_AGREE_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B4', None
    if ACK_ONLY_RE.match(core):
        return 'HOLD_CHAT', None, None
    return None, None, None
