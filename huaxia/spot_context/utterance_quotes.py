"""现券上下文引擎：口语解析逐行阶段 C（槽位提取、L1~L5 目标归属与尾数还原）。"""
from __future__ import annotations

from decimal import Decimal
import copy
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        ACCOUNT_KEYWORDS_RE, AMOUNT_NUMBER_PATTERN, AMOUNT_UNIT_PATTERN, BOND_CODE_FULL_RE,
        CONFIRM_NEGATION_GUARD_RE, EXPLICIT_INTEGER_YIELD_RE, MARKET_TRADE_REF_RE, ORAL_DONE_RE,
        QUESTION_MARKER_RE, SETTLEMENT_TOKEN_RE, TENOR_TOKEN_RE, _ASK_BID_PRICE, _ASK_OFR_PRICE,
        _AT_TRADE_OFFER, _EXPLICIT_QUOTE_DIR_RE, _LOT_ACTION_RE, _NEW_INQUIRY_VOLUME_RE, _PRODUCT_CHANGE_RE,
        _PROTECTED_NUMBER, _QUOTED_TAKE, _REF_SIZE, _as_profile, _bond_identity_conflict, _deal_exercise_flag,
        _extract_deal_counterparty, _inquiry_matches_bond, _instrument_spans, _matches_anchor, _spot_size_terms,
        _standalone_product, _strip_confirm_decor, amount_expression_spans, classify_bond_category,
        extract_price_form_token, norm_spot_text, parse_single_volume, resolve_delivery_date,
        resolve_integer_yield, resolve_shorthand_yield, round_half_up_2,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _alloc_id, _anchor_reference_yield, _bond_key, _deal_for_inquiry, _detect_direction,
        _extract_new_bond_from_line, _field_anchor_key, _find_anchor_key, _inquiry_by_id,
        _inquiry_on_message_day, _is_focus_closed, _ledger_inquiry, _link_message_entity, _live_deals,
        _locked_inquiry_for_bond, _match_explicit_bonds_in_text, _mention_price, _num_close,
        _own_identity_name_regex, _sent_bond_anchor,
    )
    from huaxia.spot_context.reference_ctx import (
        _availability_anchor, _parse_fuzzy_inquiry_utterance, _reference_price_for_anchor, _reply_targets_deal,
    )
    from huaxia.spot_context.inquiry_ops import _reaffirmed_rate
    from huaxia.spot_context.quote_ops import _resolve_target_context, _take_stated_lot
    from huaxia.spot_context.amend_ops import _unique_amend_deal
    from huaxia.spot_context.deal_ops import _tranche_offer

def _utterance_line_extract_slots(uctx: dict, lctx: dict) -> bool:
    """口语解析逐行阶段 C：标的/户名/交割/数量/价格槽位提取、模糊询价、L1~L5 目标归属与尾数还原。"""
    state = uctx['state']
    message = uctx['message']
    mid = uctx['mid']
    identity_profile = uctx['identity_profile']
    reference = uctx['reference']
    refs = uctx['refs']
    referenced = uctx['referenced']
    ref_bkeys = uctx['ref_bkeys']
    rep = uctx['rep']
    retreat = uctx['retreat']
    sent_reference = uctx['sent_reference']
    has_formatted_quote = uctx['has_formatted_quote']
    same_message_quote = uctx['same_message_quote']
    same_message_anchor = uctx['same_message_anchor']
    fuzzy_results = uctx['fuzzy_results']
    current_items = uctx['current_items']
    shorthands = uctx['shorthands']
    intents = uctx['intents']
    issues = uctx['issues']
    attribution_records = uctx['attribution_records']
    target_inquiry_ids = uctx['target_inquiry_ids']
    target_fuzzy_inquiry_ids = uctx['target_fuzzy_inquiry_ids']
    gate_reasons = uctx['gate_reasons']
    direction = lctx['direction']
    is_sent = lctx['is_sent']
    line_message = lctx['line_message']
    ln = lctx['ln']
    ln_work = lctx['ln_work']
    seg_rec = lctx['seg_rec']
    seg_text_base = lctx['seg_text_base']
    availability = lctx['availability']
    line_had_conditional_stripped = lctx['line_had_conditional_stripped']
    # 先保留完整券名和券码，再识别账户、交割，最后分配余下的数量、价格、方向。
    # 注意：masked 直接建立在等长空白遮罩后的 ln_work 上，所有下标与 seg_text_base 严格 1:1 对齐！
    masked = list(ln_work)

    def mask_span(a: int, b: int, kind: str | None = None, val=None, *, field: str | None = None, side: str | None = None) -> None:
        for idx in range(max(0, a), min(len(masked), b)):
            masked[idx] = ' '
        if seg_rec is not None and kind:
            seg_rec.add_consumed(a, b, kind, val, field=field, side=side)

    reserved_identity = _instrument_spans(ln_work)
    for a, b in reserved_identity:
        mask_span(a, b)

    # 时间戳、期限、托管账号、清算及产品户不能挪用标的中的字符。
    for tm in re.finditer(r'(?<![0-9])\d{1,2}:\d{2}(?::\d{2})?(?![0-9])|(?<![0-9])\d{10,16}(?![0-9])', ''.join(masked)):
        t_kind = 'time' if ':' in tm.group(0) else 'account'
        mask_span(tm.start(), tm.end(), t_kind, tm.group(0))
    for ten_m in list(TENOR_TOKEN_RE.finditer(''.join(masked))):
        mask_span(ten_m.start(), ten_m.end(), 'tenor', ten_m.group(0))
    for mat_m in list(re.finditer(r'(?:到期日|行权日)\s*[:：]?\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}', ''.join(masked))):
        mask_span(mat_m.start(), mat_m.end(), 'tenor', mat_m.group(0))

    settlement_raw = None
    sm = SETTLEMENT_TOKEN_RE.search(''.join(masked))
    if sm:
        settlement_raw = re.sub(r'\s+', '', sm.group(0)).upper()
        mask_span(sm.start(), sm.end(), 'settlement', settlement_raw)
    else:
        # 确定性修改清算（「改清算明天」「清算改为今天」「交割改到T+1」）：新值写入清算要素
        smod = re.search(
            r'(?:改(?:清算|交割)(?:为|成|到)?|(?:清算|交割)\s*(?:改为|改成|改到|更正为))\s*'
            r'(今天|明天|后天|[Tt]\s*\+\s*[0-2]|\+[0-2]|\d{1,2}\.\d{1,2}|\d{4})(?!\d)',
            ''.join(masked),
        )
        if smod:
            settlement_raw = re.sub(r'\s+', '', smod.group(1)).upper()
            if re.fullmatch(r'\d{4}', settlement_raw):
                settlement_raw = settlement_raw[:2] + '.' + settlement_raw[2:]
            if settlement_raw[0].isdigit() and not resolve_delivery_date(settlement_raw, message.get('message_time')):
                settlement_raw = None
            mask_span(smod.start(), smod.end(), 'settlement', settlement_raw)

    for metadata in _PROTECTED_NUMBER.finditer(''.join(masked)):
        if not re.match(r'产品|账户|户名', metadata[0]) or not ACCOUNT_KEYWORDS_RE.search(metadata[0]):
            mask_span(*metadata.span())

    accounts_found = []
    standalone = _standalone_product(message.get('raw_text') or '') if (
        not reserved_identity and is_sent and message.get('source_text_complete') is not False
        and norm_spot_text(message.get('raw_text') or '').strip() == ln.strip()
    ) else None
    if standalone and (referenced or sum(not _is_focus_closed(state, x)
                                         for x in _active_inquiries(state)) == 1):
        accounts_found.append(standalone)
        mask_span(0, len(masked), 'account', standalone)
    for am in list(ACCOUNT_KEYWORDS_RE.finditer(''.join(masked))):
        if not re.search(r'MTN|PPN|SCP|CP|CD|永续|二级', am.group(0), re.I):
            accounts_found.append(am.group(0).strip())
            mask_span(am.start(), am.end(), 'account', am.group(0).strip())
    for gm in list(re.finditer(r'(?:(?<=放)|(?<=放在))\s*([A-Za-z\u4e00-\u9fff][A-Za-z0-9\u4e00-\u9fff\-（）()]{0,18}?\d+\s*号)', ''.join(masked))):
        if not re.search(r'MTN|PPN|SCP|CP|CD|永续|二级', gm.group(1), re.I):
            accounts_found.append(gm.group(1).strip())
            mask_span(gm.start(1), gm.end(1), 'account', gm.group(1).strip())
    account_raw = ' / '.join(dict.fromkeys(accounts_found)) if accounts_found and is_sent else None
    if accounts_found and not reserved_identity and not is_sent and not re.search(r'\d|bid|ofr|买|卖|出|收|给', ''.join(masked), re.I):
        gate_reasons.append('HOLD_CHAT')
        if 'ACK' not in intents:
            intents.append('ACK')
        return True

    # 还原保留段，已知别名和新券必须在同一坐标上比较。优先完整标的。
    for a, b in reserved_identity:
        masked[a:b] = ln_work[a:b]
    pre_alias_text = ''.join(masked)
    explicit_ancs, anc_spans = _match_explicit_bonds_in_text(state, pre_alias_text)
    raw_code, raw_mkt, raw_name, raw_spans = _extract_new_bond_from_line(pre_alias_text)
    if raw_code and BOND_CODE_FULL_RE.search(pre_alias_text):
        explicit_ancs = [a for a in explicit_ancs if a.get('bond_code') in (None, raw_code)
                         and a.get('market') in (None, raw_mkt)]
        if not explicit_ancs:
            anc_spans = []
    if explicit_ancs and raw_name and not _find_anchor_key(state, raw_code, raw_name):
        conflicting = [a for a in explicit_ancs if _bond_identity_conflict(raw_name, a.get('bond_name'))]
        if conflicting and len(conflicting) == len(explicit_ancs):
            explicit_ancs, anc_spans = [], []
    for sp in anc_spans:
        tok_b = pre_alias_text[sp[0]:sp[1]]
        b_kind = 'bond_code' if re.match(r'^\d{6,9}', tok_b) else 'bond_name'
        mask_span(sp[0], sp[1], b_kind, tok_b)

    cur_before_new = ''.join(masked)
    new_code, new_mkt, new_name, new_spans = _extract_new_bond_from_line(cur_before_new)
    for sp in new_spans:
        tok_nb = cur_before_new[sp[0]:sp[1]]
        nb_kind = 'bond_code' if re.match(r'^\d{6,9}', tok_nb) else 'bond_name'
        mask_span(sp[0], sp[1], nb_kind, tok_nb)
    # 清理空括号如 "( .SH )"（用等长空格替换，保持下标 1:1）
    work_s = re.sub(
        r'\(\s*(?:\.(?:SH|SZ|IB|BJ))?\s*\)',
        lambda m_p: ' ' * (m_p.end() - m_p.start()),
        ''.join(masked),
    )
    masked = list(work_s)

    if (new_code or new_name) and explicit_ancs:
        # 只报了券码、券名被已知的无码锚点命中（如对手先发「24蚌高01 1.99/1.97」，我方再发「253638.SH 24蚌高01 2.00 bid」）：
        # 把券名补回来，并沿用该锚点（含对手盘口），不再丢掉券名
        if new_code and not new_name and len(explicit_ancs) == 1 and not explicit_ancs[0].get('bond_code') and explicit_ancs[0].get('bond_name'):
            new_name = explicit_ancs[0]['bond_name']
        if not any(
            (new_code and a.get('bond_code') == new_code) or (new_name and a.get('bond_name') == new_name)
            for a in explicit_ancs
        ):
            explicit_ancs = []

    # 预先识别净价/全价带关键字表达式（如 "净价99.11"、"全价102.83"、"83全价bid"），遮罩以免其数字被误作数量或收益率尾数
    pre_price_form_info = extract_price_form_token(''.join(masked))
    if pre_price_form_info is not None:
        pf_a, pf_b = pre_price_form_info['span']
        for idx_pf in range(max(0, pf_a), min(len(masked), pf_b)):
            masked[idx_pf] = ' '

    # 阶段3：旧量、新量和加总分项全部遮罩。只有最终数量参与写入。
    volume_wan = raw_vol_token = vol_span = None
    size_evidence = ''.join(masked)
    volume_text = re.sub(r'(?<![A-Za-z])(?:bid|ofr|offer)(?=\d)', lambda m: ' ' * len(m[0]), size_evidence, flags=re.I)
    # 多券引用已用对侧可执行价唯一选档。尾数即使以 00 结尾也不能再作第二笔量。
    # 只遮罩数量扫描的副本，下面的收益率还原仍使用完整原位数字。
    if (reference or {}).get('resolved_offer_id'):
        take = _QUOTED_TAKE.fullmatch(volume_text)
        if take and take[1]:
            volume_text = ' ' * take.end(1) + volume_text[take.end(1):]
    size_spans, invalid_size, old_size, delta_sign = _spot_size_terms(
        volume_text, priced_quote=bool((raw_code or new_code or explicit_ancs)
                                       and _EXPLICIT_QUOTE_DIR_RE.search(ln)
                                       and (not is_sent or re.fullmatch(
                                           r'\s*(?:bid|ofr|offer|买入|卖出)\s*'
                                           r'(?:\d{1,2}\.\d+%?\s+\d{3,5}(?:\.00)?|\d{3,5}(?:\.00)?\s+\d{1,2}\.\d+%?)\s*',
                                           volume_text, re.I))),
        cash_offer=bool(is_sent and pre_price_form_info),
    )
    if invalid_size:
        issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
        gate_reasons.append('DEAL_VOLUME_CONFLICT')
        state['sources'][mid]['invalid_terms'] = True
        # 首次明确报出一只券的独立价格时保留价格，非法数量不参与报价或后续确认。
        bad = amount_expression_spans(volume_text, domain='spot')[1]
        if (is_sent and new_code and not explicit_ancs and not referenced and not size_spans and len(bad) == 1
                and _EXPLICIT_QUOTE_DIR_RE.search(ln) and not _LOT_ACTION_RE.search(ln)
                and re.fullmatch(rf'{AMOUNT_NUMBER_PATTERN}\s*{AMOUNT_UNIT_PATTERN}', volume_text[slice(*bad[0])], re.I)
                and re.search(r'(?<![\d.])\d{1,2}\.\d+', volume_text[:bad[0][0]] + ' ' + volume_text[bad[0][1]:])):
            mask_span(*bad[0])
        else:
            if 'CHAT' not in intents:
                intents.append('CHAT')
            return True
    size_parts = []
    if size_spans:
        for a, b, _, _ in size_spans:
            mask_span(a, b)
        a, b, volume_wan, size_parts = size_spans[-1]
        vol_span = a, b
        raw_vol_token = size_evidence[a:b]
        if re.search(r'[kKeEwW+]', raw_vol_token):
            shorthands.append({
                'raw_token': raw_vol_token, 'resolved_value': volume_wan, 'unit': '万元',
                'kind': 'SPOT_VOLUME', 'anchor_yield_pct': None,
                'explanation': f"现券数量简写 '{raw_vol_token}' 换算为 {volume_wan:g} 万元",
            })

    # 阶段4：提取价格表达式（估值+BP / 净价 / 全价 / 标准小数收益率 / 非规范性 2~4 位尾数 / 整数收益率）
    cur_s = ''.join(masked)
    val_bp_m = re.search(r'估值\s*([+-])\s*(\d+(?:\.\d+)?)\s*(?:bp)?', cur_s, re.I)
    dual_broker_m = re.search(
        r'ofr(?:好到|退到|在)?\s*(\d+\.\d+).*?(?:你|你们|您)\s*bid\s*(\d+\.\d+)',
        cur_s,
        re.I,
    )
    # S4 / FR-02.2 / FR-06.1：对手话里单独的「你/你们/您 Bid 2.64 / 华夏理财 Bid 2.64 / 你Ofr 2.30」是替我方报的价，写我方价；
    # 对手价仍按 K3 取盘口对侧。不带价格的「你bid多少/你bid吗」不匹配。
    you_side_m = None
    if not is_sent and dual_broker_m is None:
        you_side_m = re.search(r'(?:你|你们|您)\s*(?:的\s*)?(bid|ofr|offer)\s*[:：]?\s*(\d+\.\d+)(?![0-9])', cur_s, re.I)
        if you_side_m is None:
            own_pat_ys = _own_identity_name_regex(identity_profile)
            if own_pat_ys:
                ln_work_masked_ext = cur_s
                for ex_tok in sorted((_as_profile(identity_profile).get('external_lookalikes') or ()), key=len, reverse=True):
                    if ex_tok and ex_tok in ln_work_masked_ext:
                        ln_work_masked_ext = ln_work_masked_ext.replace(ex_tok, ' ' * len(ex_tok))
                you_side_m = re.search(
                    rf'(?:{own_pat_ys})\s*(?:的\s*)?(bid|ofr|offer)\s*[:：]?\s*(\d+\.\d+)(?![0-9])',
                    ln_work_masked_ext,
                    re.I,
                )

    decimal_yields: list[float] = []
    decimal_yield_spans: list[tuple[int, int]] = []
    explicit_int_token = None
    explicit_int_span: tuple[int, int] | None = None
    explicit_int_exercise = None
    if not val_bp_m and pre_price_form_info is None:
        for ym in re.finditer(r'(?<![0-9.])(\d+\.\d+)\*{0,2}%?', cur_s):
            yv = float(ym.group(1))
            if 0.3 <= yv <= 15.0:
                decimal_yields.append(yv)
                decimal_yield_spans.append(ym.span())
        if not decimal_yields:
            eim = EXPLICIT_INTEGER_YIELD_RE.search(cur_s)
            if eim:
                yv_int = float(eim.group(1))
                if 0.5 <= yv_int <= 12.0:
                    decimal_yields.append(yv_int)
                    decimal_yield_spans.append(eim.span())
                    explicit_int_token = eim.group(0).strip()
                    explicit_int_span = eim.span()
                    explicit_int_exercise = eim.group(2) or eim.group(3)

    digit_tokens: list[str] = []
    digit_token_spans: list[tuple[int, int]] = []
    if not val_bp_m and pre_price_form_info is None and not decimal_yields:
        for dm in re.finditer(r'(?<![0-9.])(\d{2,4})(?![0-9.%号])', cur_s):
            digit_tokens.append(dm.group(1))
            digit_token_spans.append(dm.span())

    # 方案A：在执行单券 L1~L5 归属前，先检测是否为「模糊/品种宽口径寻券」
    if not (new_code or new_name) and not explicit_ancs and same_message_anchor is None:
        fuzzy_spec = _parse_fuzzy_inquiry_utterance(ln, direction)
        if fuzzy_spec is not None:
            sfi_id = _alloc_id(state, 'fuzzy_inquiry', 'sfi')
            sfi_entity = {
                'fuzzy_inquiry_id': sfi_id,
                'entity_type': 'fuzzy_inquiry',
                'version': 1,
                'status': 'open',
                'created_message_id': mid,
                'updated_message_id': mid,
                'source_message_ids': [mid],
                'sender_id': message.get('sender_id'),
                'message_direction': direction,
                'candidate_quote_ids': [],
                'derived_inquiry_ids': [],
                'fields': fuzzy_spec,
            }
            state.setdefault('fuzzy_inquiries', []).append(sfi_entity)
            state['active_fuzzy_inquiry_id'] = sfi_id
            state['focus_inquiry_id'] = None
            if fuzzy_results is not None:
                fuzzy_results.append(copy.deepcopy(sfi_entity))
            current_items.append(copy.deepcopy(sfi_entity))
            if target_fuzzy_inquiry_ids is not None and sfi_id not in target_fuzzy_inquiry_ids:
                target_fuzzy_inquiry_ids.append(sfi_id)
            _link_message_entity(state, mid, sfi_id)
            if seg_rec is not None:
                seg_rec.speech_act = 'QUOTE_PROPOSE'
                seg_rec.target_refs.append(sfi_id)
                seg_rec.written_fields.append('category')
            if 'FUZZY_INQUIRY' not in intents:
                intents.append('FUZZY_INQUIRY')
            attribution_records.append((
                'NEW_FUZZY_INQUIRY',
                f"新建模糊询盘 {sfi_id}（品种:{fuzzy_spec['category']} / 寻{fuzzy_spec['seeking_side']}）",
            ))
            return True

    ask_ofr_m = _ASK_OFR_PRICE.search(cur_s)
    our_bid_m = re.search(r'(?:我(?:方)?|实际)\s*bid(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)|(?<![A-Za-z])bid(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', cur_s, re.I)
    ask_bid_m = _ASK_BID_PRICE.search(cur_s)
    our_ofr_m = re.search(r'(?:我(?:方)?|实际)\s*(?:ofr|offer)(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)|(?<![A-Za-z])(?:ofr|offer)(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', cur_s, re.I)

    # 先做 L1~L5 上下文目标归属
    cand_refs_line: list[str] = []
    target_inq, target_anc, attr_level, attr_reason = None, None, 'NEW_ENTITY', '新建债券询价/报价'
    tranche = None
    if (is_sent and not referenced and not (new_code or new_name or explicit_ancs or same_message_anchor)
            and not decimal_yields and not digit_tokens and not line_had_conditional_stripped):
        tranche = _tranche_offer(state, volume_wan, ln)
    if tranche:
        target_inq = _inquiry_by_id(state, tranche['inquiry_id'])
        tf = tranche['fields']
        tk = _field_anchor_key(state, tf)
        target_anc = state['bond_anchors'].get(tk)
        attr_level, attr_reason = 'L5_TEMPORAL_FOCUS', '本方在上一笔分笔确认后明确续报不同数量'
    elif new_code or new_name:
        existing_k = _find_anchor_key(state, new_code, new_name, new_mkt)
        if existing_k:
            target_anc = state['bond_anchors'][existing_k]
            target_inq, target_anc, attr_level, attr_reason = _resolve_target_context(
                state, message, ln, [target_anc], decimal_yields, digit_tokens, reference=reference, cand_out=cand_refs_line
            )
        else:
            # R4: 即使尚未在 bond_anchors 升级，若同名无码询价已在谈也直接关联
            for cand_i in reversed(_active_inquiries(state)):
                if not _is_focus_closed(state, cand_i) and _inquiry_matches_bond(cand_i, new_code, new_name, new_mkt):
                    target_inq = cand_i
                    attr_level = 'L1_EXPLICIT_BOND'
                    attr_reason = f"显式提及债券匹配在谈询价 {cand_i['inquiry_id']}"
                    cand_refs_line.append(cand_i['inquiry_id'])
                    break
            if target_inq is None:
                act_now = _active_inquiries(state)
                if len(act_now) == 1 and not act_now[0]['fields'].get('bond_code') and not act_now[0]['fields'].get('bond_name'):
                    target_inq = act_now[0]
                    attr_level = 'L3_UNIQUE_ACTIVE'
                    attr_reason = f"补全待指定现券询价 {target_inq['inquiry_id']}"
    elif not explicit_ancs and same_message_anchor is not None:
        target_anc = same_message_anchor
        for cand_inq in reversed(_active_inquiries(state)):
            if _matches_anchor(cand_inq, same_message_anchor):
                target_inq = cand_inq
                break
        attr_level = 'L1_EXPLICIT_BOND'
        attr_reason = f"同消息指定债券 {same_message_anchor.get('bond_code') or ''} {same_message_anchor.get('bond_name') or ''}".strip()
    else:
        # 紧接刚成交轮次的纯户名补充（如 R170 "西藏111"）或交割说明（如 R238 "明天做"）优先关联刚结案的那笔询价
        is_post_deal_supplement = bool(
            not explicit_ancs
            and not referenced
            and state.get('last_closed_inquiry_id')
            and state.get('last_closed_turn_seq') == state.get('turn_seq', 0) - 1
            and not decimal_yields
            and not digit_tokens
            and volume_wan is None
            and pre_price_form_info is None
            and not val_bp_m
            and (
                (is_sent and account_raw)
                or re.fullmatch(r'(?:今天|明天|后天)(?:做|交割|清算)?', _strip_confirm_decor(ln))
            )
        )
        if is_post_deal_supplement:
            last_cid = state.get('last_closed_inquiry_id')
            target_inq = next((x for x in reversed(state['inquiries']) if x.get('inquiry_id') == last_cid), None)
            if target_inq is not None:
                anc_k_c = _field_anchor_key(state, target_inq['fields'])
                target_anc = state['bond_anchors'].get(anc_k_c) if anc_k_c else None
                attr_level = 'L5_TEMPORAL_FOCUS'
                attr_reason = f"成交后补充要素关联刚结案询价 {last_cid}"
            else:
                target_inq, target_anc, attr_level, attr_reason = _resolve_target_context(
                    state, message, ln, explicit_ancs, decimal_yields, digit_tokens, reference=reference, cand_out=cand_refs_line
                )
        else:
            target_inq, target_anc, attr_level, attr_reason = _resolve_target_context(
                state, message, ln, explicit_ancs, decimal_yields, digit_tokens, reference=reference, cand_out=cand_refs_line,
                volume_reply=volume_wan is not None and not referenced and not settlement_raw and not account_raw,
                has_price_expr=bool(val_bp_m or pre_price_form_info),
            )

    # 点名了已成交的券，或者会话里只剩这一笔成交、没有别的未结案询价时，
    # 把成交门闩带回来。「2.01 3000」不能因此另开询价。还有别的未结案询价且没点名时不抢焦点。
    if target_inq is None and is_sent:
        if new_code or new_name:
            lock_bkey = _bond_key(new_code, new_name)
        elif len(explicit_ancs) == 1:
            lock_bkey = _bond_key(explicit_ancs[0].get('bond_code'), explicit_ancs[0].get('bond_name'))
        else:
            live_deals = _live_deals(state)
            open_inqs = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
            lock_bkey = None
            if len(live_deals) == 1 and not open_inqs:
                live_fields = live_deals[0].get('fields') or {}
                lock_bkey = _bond_key(live_fields.get('bond_code'), live_fields.get('bond_name'))
        locked_inq = _locked_inquiry_for_bond(state, lock_bkey)
        if (locked_inq is not None and _inquiry_on_message_day(state, locked_inq, message) and (
                not raw_mkt or not raw_code or locked_inq['fields'].get('market') in (None, raw_mkt))):
            target_inq = locked_inq
            if attr_level == 'NEW_ENTITY':
                attr_level = 'L5_TEMPORAL_FOCUS'
                attr_reason = f"成交后门闩指向已成交询价 {locked_inq['inquiry_id']}"

    if seg_rec is not None:
        if not cand_refs_line:
            cand_refs_line = [i['inquiry_id'] for i in _active_inquiries(state) if not _is_focus_closed(state, i)][-5:]
        seg_rec.candidate_refs = list(dict.fromkeys(cand_refs_line))[:6]

    our_dir, speaker_side = _detect_direction(ln, direction, identity_profile=identity_profile)
    if retreat:
        # 本方退价后再出是独立卖盘。只取原券和收益率锚点，不能改动原询价与成交。
        target_anc, volume_wan = retreat[1:]
        our_dir = speaker_side = 'ofr'
        target_inq = None
        new_code, new_name, new_mkt = (target_anc.get(k) for k in ('bond_code', 'bond_name', 'market'))
        attr_level, attr_reason = 'L1_EXPLICIT_BOND', '唯一命中原成交，按本方退价后重新出券'
    elif referenced and not _NEW_INQUIRY_VOLUME_RE.search(ln):
        # 口头成交与正式回单的消息引用锁定成交本身，包括跨日后的历史询价。
        cited = _reply_targets_deal(state, line_message)
        if cited is not None and (volume_wan is not None or settlement_raw or _PRODUCT_CHANGE_RE.search(ln)):
            cf = cited['fields']
            if ((raw_code and raw_code != cf.get('bond_code')) or (raw_mkt and raw_mkt != cf.get('market'))
                    or (raw_name and _bond_identity_conflict(raw_name, cf.get('bond_name')))):
                issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
                gate_reasons.append('DEAL_LOCKED')
                return True
            target_inq = _ledger_inquiry(state, cited.get('inquiry_id'))
            target_anc = cf
            attr_level, attr_reason = 'L2_REPLY_REFERENCE', '按成交消息引用锁定原单'
    if old_size is not None or delta_sign:
        # 增减和旧量校验只允许一个可核实的原量，不能使用另一个交易方的市场量。
        target_deal = (_reply_targets_deal(state, line_message) if referenced else
                       _deal_for_inquiry(state, target_inq) if target_inq else _unique_amend_deal(state, line_message))
        base = (target_deal or target_inq or {}).get('fields') or {}
        base_size = base.get('volume_wan' if target_deal or is_sent else 'counter_volume_wan')
        if base_size is not None and delta_sign:
            volume_wan = float(Decimal(str(base_size)) + delta_sign * Decimal(str(volume_wan)))
            size_parts = []
        if (base_size is None or volume_wan <= 0 or (old_size is not None and not _num_close(base_size, old_size))
                or (not referenced and not (new_code or new_name or explicit_ancs)
                    and sum(not _is_focus_closed(state, i) for i in _active_inquiries(state)) > 1)):
            issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
            gate_reasons.append('DEAL_VOLUME_CONFLICT')
            state['sources'][mid]['invalid_terms'] = True
            intents.append('CHAT')
            return True
    if is_sent and _strip_confirm_decor(ln) == '拿' and our_dir is None:
        our_dir, speaker_side = 'bid', 'bid'
    if our_dir is None and _NEW_INQUIRY_VOLUME_RE.search(ln):
        if re.search(r'(?:继续|还|再)?(?:要|收|拿|买)|(?<![A-Za-z])(?:tkn|taken)(?![A-Za-z])', ln, re.I):
            our_dir = 'bid' if is_sent else 'ofr'
            speaker_side = 'bid'
        elif re.search(r'(?:继续|还|再)?(?:出|卖)|(?<![A-Za-z])(?:gvn|given)(?![A-Za-z])', ln, re.I):
            our_dir = 'ofr' if is_sent else 'bid'
            speaker_side = 'ofr'
    if (is_sent and not retreat and not referenced and target_inq is None and target_anc and digit_tokens
            and not target_anc.get('mention_source') and (new_code or new_name or explicit_ancs)):
        recent_bond = _sent_bond_anchor(state, message)
        if (recent_bond and _bond_key(target_anc.get('bond_code'), target_anc.get('bond_name')) == recent_bond['bond_key']
                and target_anc.get('market') in (None, recent_bond.get('market'))
                and (not raw_code or raw_code == recent_bond.get('bond_code'))
                and (not BOND_CODE_FULL_RE.search(pre_alias_text) or raw_mkt == recent_bond.get('market'))):
            target_anc = recent_bond
    if seg_rec is not None and our_dir is not None:
        for dm_kw in re.finditer(r'(?<![A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])|挂卖|买入|卖出|(?<![充查])收|(?<![退发])出|给我|给你|点|拿|要', seg_text_base, re.I):
            seg_rec.add_consumed(dm_kw.start(), dm_kw.end(), 'direction', our_dir)
            break
    if seg_rec is not None:
        ex_m = re.search(r'行权|到期', seg_text_base)
        if ex_m:
            seg_rec.add_consumed(ex_m.start(), ex_m.end(), 'exercise', ex_m.group(0))

    anchor_ref_y = _anchor_reference_yield(
        target_anc,
        prefer_side=our_dir or (target_inq['fields'].get('our_direction') if target_inq else None),
    )
    if anchor_ref_y is None and target_inq is not None:
        anchor_ref_y = target_inq['fields'].get('yield_pct') or target_inq['fields'].get('counter_yield_pct')
    if anchor_ref_y is None and digit_tokens and is_sent:
        anchor_ref_y = _mention_price(state, target_anc, our_dir)
    shorthand_cap_bp: float | None = 45.0
    referenced_target = bool(
        reference
        and reference.get('has_reference')
        and target_anc is not None
        and (attr_level == 'L2_REPLY_REFERENCE' or target_anc.get('bond_key') in ref_bkeys)
    )
    if referenced_target and digit_tokens and not retreat:
        ref_anchor_y = _reference_price_for_anchor(reference, target_anc)
        if ref_anchor_y is not None:
            anchor_ref_y = ref_anchor_y
        if anchor_ref_y is not None:
            shorthand_cap_bp = None
    if availability:
        rate = availability['rate']
        anchor_ref_y = _availability_anchor(state, line_message, target_inq, target_anc, refs)
        asked = float(rate) if '.' in rate else resolve_shorthand_yield(rate, anchor_ref_y)
        if (anchor_ref_y is None or asked is None or not 0.3 <= asked <= 15 or volume_wan is not None
                or not (decimal_yields or digit_tokens) or (reference or {}).get('diverged')
                or abs(asked - anchor_ref_y) > 0.45):
            gate_reasons.append('QUESTION')
            intents.append('CHAT')
            if rep is not None:
                rep.gate('QUESTION', speech_act='QUESTION')
            return True
        our_dir, speaker_side = ('bid' if is_sent else 'ofr'), 'bid'
        if seg_rec is not None:
            seg_rec.add_consumed(availability.end('rate'), availability.end(), 'direction', our_dir)

    # 用目标锚点/询价已有的净价/全价重新解析 2 位净价/全价简写（如 "83全价bid" 在已有 102.xx 全价上下文时还原为 102.83）
    price_form_detected = None
    net_price = None
    full_price = None
    if pre_price_form_info is not None:
        anc_net = (target_inq['fields'].get('net_price') if target_inq else None) or (target_anc or {}).get('net_price')
        anc_full = (target_inq['fields'].get('full_price') if target_inq else None) or (target_anc or {}).get('full_price')
        pf_resolved = extract_price_form_token(ln_work, anchor_net=anc_net, anchor_full=anc_full) or pre_price_form_info
        price_form_detected = pf_resolved['price_form']
        if price_form_detected == '净价':
            net_price = pf_resolved['value']
        elif price_form_detected == '全价':
            full_price = pf_resolved['value']
        if seg_rec is not None:
            pf_s, pf_e = pf_resolved['span']
            seg_rec.add_consumed(pf_s, pf_e, 'net_price', pf_resolved['value'])
        # 首轮现金报价旁的裸百分比可能只是参考值，仍由模型校验。明确标注的收益率、
        # 已归属到在谈询价的并列报盘才可随本侧现金价一起承接。
        if not val_bp_m:
            for ym in re.finditer(r'(?<![0-9.])(\d+\.\d+)\*{0,2}%?', cur_s):
                if re.search(r'估值|票面|中债|中证', cur_s[:ym.start()]):
                    continue
                labeled = re.search(r'(?:收益率|YTM|行权|到期)\s*[:：]?\s*$', cur_s[:ym.start()], re.I)
                if (labeled or re.match(r'\s*(?:行权|到期)', cur_s[ym.end():])
                        or (target_inq is not None and ym[0].endswith('%'))):
                    yv = float(ym.group(1))
                    if 0.3 <= yv <= 15.0:
                        decimal_yields.append(yv)
                        decimal_yield_spans.append(ym.span())

    yield_pct = None
    counter_override_y = None
    price_notation = None
    raw_price_token = None
    adopted_yield_span: tuple[int, int] | None = None
    reaffirmed = False
    adopted_yield_kind = 'yield'
    pending_unanchored_tok = None

    if is_sent and ask_ofr_m:
        our_dir = 'bid'
        counter_override_y = float(ask_ofr_m.group(1))
        bid_str = (our_bid_m.group(1) or our_bid_m.group(2)) if our_bid_m else None
        yield_pct = float(bid_str) if bid_str else None
        price_notation = 'ABSOLUTE'
        raw_price_token = f"bid={yield_pct}/询ofr={counter_override_y}" if yield_pct is not None else f"询ofr={counter_override_y}"
        if seg_rec is not None:
            seg_rec.add_consumed(*ask_ofr_m.span(1), 'yield', counter_override_y, field='counter_yield_pct', side='counter')
            if our_bid_m:
                g_idx = 1 if our_bid_m.group(1) else 2
                seg_rec.add_consumed(*our_bid_m.span(g_idx), 'yield', yield_pct, field='yield_pct', side='our')
    elif is_sent and ask_bid_m:
        our_dir = 'ofr'
        counter_override_y = float(ask_bid_m.group(1))
        ofr_str = (our_ofr_m.group(1) or our_ofr_m.group(2)) if our_ofr_m else None
        yield_pct = float(ofr_str) if ofr_str else None
        price_notation = 'ABSOLUTE'
        raw_price_token = f"ofr={yield_pct}/询bid={counter_override_y}" if yield_pct is not None else f"询bid={counter_override_y}"
        if seg_rec is not None:
            seg_rec.add_consumed(*ask_bid_m.span(1), 'yield', counter_override_y, field='counter_yield_pct', side='counter')
            if our_ofr_m:
                g_idx = 1 if our_ofr_m.group(1) else 2
                seg_rec.add_consumed(*our_ofr_m.span(g_idx), 'yield', yield_pct, field='yield_pct', side='our')
    elif dual_broker_m and not is_sent:
        counter_override_y = float(dual_broker_m.group(1))
        yield_pct = float(dual_broker_m.group(2))
        our_dir = 'bid'
        if seg_rec is not None:
            seg_rec.add_consumed(*dual_broker_m.span(1), 'yield', counter_override_y, field='counter_yield_pct', side='counter')
            seg_rec.add_consumed(*dual_broker_m.span(2), 'yield', yield_pct, field='yield_pct', side='our')
        price_notation = 'ABSOLUTE'
        raw_price_token = dual_broker_m.group(0)
    elif you_side_m is not None:
        yield_pct = float(you_side_m.group(2))
        our_dir = 'bid' if you_side_m.group(1).lower() == 'bid' else 'ofr'
        speaker_side = 'ofr' if our_dir == 'bid' else 'bid'
        price_notation = 'ABSOLUTE'
        raw_price_token = you_side_m.group(0)
        if seg_rec is not None:
            seg_rec.add_consumed(*you_side_m.span(2), 'yield', yield_pct, field='yield_pct', side='our')
    elif val_bp_m:
        sign = 1.0 if val_bp_m.group(1) == '+' else -1.0
        bp_val = float(val_bp_m.group(2))
        raw_price_token = val_bp_m.group(0).strip()
        price_notation = 'VALUATION_BP'
        cnbd_base = (target_anc or {}).get('valuation_cnbd') or anchor_ref_y
        if cnbd_base is not None:
            raw_calc = Decimal(str(cnbd_base)) + Decimal(str(sign * bp_val)) / Decimal('100')
            # R8 第5条 & 业务口径：仅『估值±xbp』保留小数点两位四舍五入（如 2.2306 + 3bp -> 2.26），其余任何非估值±x报价均不做2位小数四舍五入
            yield_pct = round_half_up_2(raw_calc)
            adopted_yield_span = val_bp_m.span()
            adopted_yield_kind = 'valuation_bp'
            shorthands.append({
                'raw_token': raw_price_token,
                'resolved_value': yield_pct,
                'unit': '%',
                'kind': 'VALUATION_BP',
                'anchor_yield_pct': cnbd_base,
                'bond_code': (target_anc or {}).get('bond_code'),
                'bond_name': (target_anc or {}).get('bond_name'),
                'explanation': f"估值加减点 '{raw_price_token}' 基于锚点 {cnbd_base}% 折算为 {yield_pct}%",
            })
    elif decimal_yields:
        yield_pct = decimal_yields[0]
        adopted_yield_span = explicit_int_span or decimal_yield_spans[0]
        adopted_yield_kind = 'yield'
        price_notation = 'ABSOLUTE'
        raw_price_token = explicit_int_token or str(yield_pct)
    elif digit_tokens:
        reaffirmed = not availability and not referenced and not is_sent and _reaffirmed_rate(
            state, message, target_inq, digit_tokens, anchor_ref_y)
        for d_idx, dtok in enumerate(digit_tokens):
            if reaffirmed and d_idx == 0:
                continue
            resolved = resolve_shorthand_yield(dtok, anchor_ref_y, max_bp_diff=shorthand_cap_bp)
            if resolved is None and anchor_ref_y is None and (new_code or new_name or explicit_ancs) and len(dtok) == 2:
                cat_hint = classify_bond_category(new_name or (target_anc or {}).get('bond_name'), new_code or (target_anc or {}).get('bond_code'))
                d_int = int(dtok)
                synthetic_anchor = 1.65 if (cat_hint in ('CD', 'SCP') and d_int >= 35) else (1.90 if d_int >= 90 else 2.0 + d_int / 100.0)
                resolved = resolve_shorthand_yield(dtok, synthetic_anchor, max_bp_diff=45.0)
                if resolved is not None:
                    pending_unanchored_tok = dtok
            if resolved is not None:
                yield_pct = resolved
                adopted_yield_span = digit_token_spans[d_idx]
                adopted_yield_kind = 'yield_shorthand'
                price_notation = 'YIELD_SHORTHAND'
                raw_price_token = dtok
                shorthands.append({
                    'raw_token': dtok,
                    'resolved_value': resolved,
                    'unit': '%',
                    'kind': 'YIELD_SHORTHAND',
                    'anchor_yield_pct': anchor_ref_y,
                    'bond_code': (target_anc or {}).get('bond_code') or new_code,
                    'bond_name': (target_anc or {}).get('bond_name') or new_name,
                    'reference_anchor': bool(shorthand_cap_bp is None),
                    'explanation': (
                        (
                            f"引用消息中该券价格 {anchor_ref_y}% 为锚点（有引用不设基点上限），非规范性数字 '{dtok}' 取锚点整数 -1/0/+1 三档中最近一档 {resolved}%"
                            if shorthand_cap_bp is None
                            else f"非规范性数字 '{dtok}' 结合上下文锚点 {anchor_ref_y}% 识别为 {resolved}%"
                        )
                        if anchor_ref_y is not None
                        else f"首轮非规范性数字 '{dtok}' 按品种区间识别为 {resolved}%（后续盘口到达自动复核）"
                    ),
                })
                break
    elif pre_price_form_info is None:
        int_m = re.search(r'(?<![0-9.])([1-8])\s*(?:bid|ofr|%|是吧|[?？])', cur_s, re.I)
        if int_m:
            resolved_int = resolve_integer_yield(int_m.group(1), anchor_ref_y)
            if resolved_int is not None:
                yield_pct = resolved_int
                adopted_yield_span = int_m.span(1)
                adopted_yield_kind = 'yield_shorthand'
                price_notation = 'YIELD_SHORTHAND'
                raw_price_token = int_m.group(1)
                shorthands.append({
                    'raw_token': int_m.group(1),
                    'resolved_value': resolved_int,
                    'unit': '%',
                    'kind': 'INTEGER_YIELD',
                    'anchor_yield_pct': anchor_ref_y,
                    'bond_code': (target_anc or {}).get('bond_code') or new_code,
                    'bond_name': (target_anc or {}).get('bond_name') or new_name,
                    'explanation': f"整数简写 '{int_m.group(0).strip()}' 结合锚点识别为 {resolved_int}%",
                })

    if net_price is not None and price_notation is None:
        price_notation = 'NET_PRICE'
        raw_price_token = pre_price_form_info['raw_token'] if pre_price_form_info else str(net_price)
    elif full_price is not None and price_notation is None:
        price_notation = 'FULL_PRICE'
        raw_price_token = pre_price_form_info['raw_token'] if pre_price_form_info else str(full_price)

    # S3（业务裁决，取代原 R31/B4 门控）：我方「可以 + 量」（如 R31「可以2000」）是我方自己报的量，写我方量。
    # 疑问（可以2000吗）与条件（不行就…）已在前置门闩剥离；这里只再拦否定/反问写法（不可以2000、可以2000么）。
    if (
        is_sent
        and target_inq is not None
        and yield_pct is None
        and volume_wan is not None
        and not referenced_target
        and re.fullmatch(r'\S*可以\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)?\S*', _strip_confirm_decor(ln), re.I)
        and CONFIRM_NEGATION_GUARD_RE.search(ln)
    ):
        if rep is not None:
            rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
            if vol_span:
                seg_rec.add_consumed(*vol_span, 'hold')
        if 'ACK' not in intents:
            intents.append('ACK')
        target_inquiry_ids.append(target_inq['inquiry_id'])
        attribution_records.append((attr_level, attr_reason))
        return True

    if seg_rec is not None:
        side_lbl = 'our' if is_sent else 'counter'
        if vol_span is not None and volume_wan is not None:
            seg_rec.add_consumed(vol_span[0], vol_span[1], 'volume', volume_wan, field='volume_wan' if is_sent else 'counter_volume_wan', side=side_lbl)
        if adopted_yield_span is not None and yield_pct is not None:
            seg_rec.add_consumed(adopted_yield_span[0], adopted_yield_span[1], adopted_yield_kind, yield_pct, field='yield_pct' if is_sent else 'counter_yield_pct', side=side_lbl)

    # S14(sent): 我方转发中介带尾部双边对峙播报（"Ofr好到1.75行权，你Bid1.82行权"）属转发行情，按 K1 不得误建询价
    if is_sent and dual_broker_m and sent_reference:
        if seg_rec is not None:
            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
        return True
    # 铁律：任何贴格式化行情报价的消息绝不可能是成交；且含市场成交价参考（如 "市场成交 2.30"、"1.84成交，你Ofr1.79"）绝非成交
    has_done_tail = (
        not has_formatted_quote
        and not line_had_conditional_stripped
        and not QUESTION_MARKER_RE.search(seg_text_base)
        and not MARKET_TRADE_REF_RE.search(ln)
        and bool(
            ORAL_DONE_RE.fullmatch(_strip_confirm_decor(ln))
            or re.search(
                rf'(?:(?<![A-Za-z])done(?![A-Za-z])|(?<![市场最新昨日今日二级中介外围同业未没不])成交)(?:吧|了|哈|哦|呀)?(?:\s*{_REF_SIZE})?\s*[!！。.~～]*$',
                ln,
                re.I,
            )
        )
    )
    lot_take = is_sent and not line_had_conditional_stripped and _take_stated_lot(ln)
    has_take_confirm = (
        not line_had_conditional_stripped
        and (
            lot_take
            or (is_sent and bool(re.search(r'给我[吧了呀ba~～]*|给偶[吧了呀~～]*|要了|收了|给你[吧了呀~～]*|(?<![A-Za-z])(?:tkn|taken|gvn|given)(?![A-Za-z])', ln, re.I)))
            or (
                is_sent
                and yield_pct is None
                and not decimal_yields
                and not digit_tokens
                and not CONFIRM_NEGATION_GUARD_RE.search(ln)
                and bool(re.search(r'(?<![0-9.])(?:点吧|点了吧|点一下|那我点)', ln))
            )
            or (not is_sent and bool(re.search(r'(?<![A-Za-z])(?:tkn|taken|gvn|given)(?![A-Za-z])', ln, re.I)))
        )
    )

    is_standalone_trade_tuple = bool(
        not state.get('bond_anchors')
        and not state.get('inquiries')
        and '继续' not in ln
        and (yield_pct is not None or net_price is not None or full_price is not None)
        and (volume_wan is not None or settlement_raw is not None or explicit_int_exercise is not None)
    )
    standalone_reply_cand = _reply_targets_deal(state, line_message) if referenced else None
    if (
        attr_level == 'UNRESOLVED'
        and not (new_code or new_name)
        and (yield_pct is not None or decimal_yields or digit_tokens or len(explicit_ancs) > 1)
        and not is_standalone_trade_tuple
        and not (standalone_reply_cand is not None and not standalone_reply_cand.get('inquiry_id'))
    ):
        if rep is not None:
            if len(cand_refs_line) >= 2:
                rep.mark_ambiguous(cand_refs_line)
            else:
                rep.gate('NO_TARGET')
        attribution_records.append((attr_level, attr_reason))
        if 'CHAT' not in intents and not intents:
            intents.append('CHAT')
        return True

    deal_ex_flag = _deal_exercise_flag(ln)
    deal_cp_name = _extract_deal_counterparty(ln)
    has_inquiry_slot = any(
        x is not None
        for x in (
            new_code,
            new_name,
            yield_pct,
            counter_override_y,
            net_price,
            full_price,
            volume_wan,
            settlement_raw,
            account_raw,
            our_dir,
        )
    ) or bool(explicit_ancs) or has_done_tail or lot_take
    has_any_slot = (has_inquiry_slot or (deal_ex_flag and (target_anc or {}).get('last_quote_id'))
                    or ((deal_ex_flag or deal_cp_name) and _live_deals(state)))
    if not has_any_slot or re.search(r'^推荐$|看看这些|不免哦|发单待定|暂时还没给到|要不了这么多|你看看要多少', ln, re.I):
        if same_message_quote is not None and re.search(r'^推荐$', ln):
            if '推荐' not in (same_message_quote['fields'].get('tags') or []):
                same_message_quote['fields'].setdefault('tags', []).append('推荐')
            if seg_rec is not None:
                seg_rec.target_refs.append(same_message_quote['quote_id'])
                seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            return True
        if 'CHAT' not in intents:
            intents.append('CHAT')
        if target_inq is not None:
            target_inquiry_ids.append(target_inq['inquiry_id'])
            attribution_records.append((attr_level, attr_reason))
        return True

    # “成交价出”是一笔明确卖报，方向取自发言方，不能由已有询价的相反方向倒推。
    sale = _AT_TRADE_OFFER.search(ln)
    if sale:
        our_dir, speaker_side = ('ofr' if is_sent else 'bid'), 'ofr'
        yield_pct = float(sale['price'])
        volume_wan = parse_single_volume(sale['amount'])
        if volume_wan is None or volume_wan <= 0 or not 0.3 <= yield_pct <= 15:
            gate_reasons.append('NO_TARGET')
            issues.append({'message_id': mid, 'code': 'INVALID_OFFER_TERMS'})
            return True
    lctx.update(
        settlement_raw=settlement_raw,
        account_raw=account_raw,
        pre_alias_text=pre_alias_text,
        explicit_ancs=explicit_ancs,
        new_code=new_code,
        new_mkt=new_mkt,
        new_name=new_name,
        volume_wan=volume_wan,
        size_evidence=size_evidence,
        invalid_size=invalid_size,
        size_parts=size_parts,
        raw_vol_token=raw_vol_token,
        dual_broker_m=dual_broker_m,
        you_side_m=you_side_m,
        digit_tokens=digit_tokens,
        target_inq=target_inq,
        target_anc=target_anc,
        attr_level=attr_level,
        attr_reason=attr_reason,
        tranche=tranche,
        our_dir=our_dir,
        speaker_side=speaker_side,
        anchor_ref_y=anchor_ref_y,
        price_form_detected=price_form_detected,
        net_price=net_price,
        full_price=full_price,
        yield_pct=yield_pct,
        counter_override_y=counter_override_y,
        price_notation=price_notation,
        raw_price_token=raw_price_token,
        reaffirmed=reaffirmed,
        pending_unanchored_tok=pending_unanchored_tok,
        has_done_tail=has_done_tail,
        has_take_confirm=has_take_confirm,
        is_standalone_trade_tuple=is_standalone_trade_tuple,
        standalone_reply_cand=standalone_reply_cand,
        deal_ex_flag=deal_ex_flag,
        deal_cp_name=deal_cp_name,
        has_inquiry_slot=has_inquiry_slot,
        sale=sale,
    )
    return False
