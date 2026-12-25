"""现券工作流核心入口编排（prepare_spot_context / finalize_spot_context）。"""
from __future__ import annotations

import copy
import json
import math
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.message_scope import message_scope, scope_history, scope_reply, strip_media_placeholders
    from huaxia.workflow_wire import loads_workflow_field, pack_workflow_field
    from huaxia.spot_reference import add_reference_risk, prepare_reference
    from huaxia.bond_identity import bond_code_parts
    from huaxia.spot_workflow.enrichment import (
        _apply_spot_canonical_enrichment, _build_master_data_index, _build_spot_entity_lookup_requests,
        _effective_workflow_direction, _enrich_with_master_data, _ensure_state_under_limit,
        _product_resolver, _reference_candidates, _security_spot_output, _spot_engine, _spot_output_pack,
        _spot_security_scan, _spot_self_direction_cues, _spot_target_line, _unpack_master_data_field,
        _unwrap_spot_model_json_text,
    )
    from huaxia.spot_workflow.prompt_budget import (
        _add_notice, _effective_vision, _has_second_person_yield_recap, _image_issue_output,
        _is_image_message, _is_spot_llm_enabled, _mask_spot_text_for_numeric_evidence, _spot_model_inquiry,
        _strip_image_placeholders, _unique_yield_evidence, _volume_has_valid_evidence,
    )

def prepare_spot_context(
    message_json: str,
    state_json: str = '{}',
    history_json: str = '[]',
    images_present: bool = False,
    master_data_json: str = '[]',
) -> dict:
    e = _spot_engine()
    message = (
        loads_workflow_field(message_json, 'message')
        if isinstance(message_json, str)
        else copy.deepcopy(loads_workflow_field(message_json, 'message'))
    )
    e['validate_spot_message'](message)
    state = e['load_spot_state'](state_json, message)
    raw_state_bd = None
    if isinstance(state_json, str) and 2 < len(state_json) <= 72000:
        try:
            raw_state_obj = json.loads(state_json)
            if isinstance(raw_state_obj, dict):
                raw_state_bd = raw_state_obj.get('business_date')
        except ValueError:
            raw_state_bd = None
    msg_bd = e['_business_date'](message)
    state_bd = state.get('business_date')
    raw_state_reusable = (
        isinstance(state_json, str)
        and 2 < len(state_json) <= 72000
        and int(state.get('version') or 0) > 0
        and isinstance(raw_state_bd, str)
        and bool(raw_state_bd)
        and raw_state_bd == state_bd
        and (msg_bd == '1970-01-01' or state_bd == msg_bd)
    )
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
    if master_data_json is None or master_data_json == '':
        master_data_json = '[]'
    else:
        master_data_json = _unpack_master_data_field(master_data_json)

    security = _spot_security_scan({'message': message, 'history': history})
    if security['verdict'] == 'block':
        sec_base_str = state_json if raw_state_reusable else _ensure_state_under_limit(state, max_chars=72000)
        blocked = _security_spot_output(message, state, security)
        return dict(
            blocked,
            fast='yes',
            image_mode='no',
            security_base_state_json=sec_base_str,
            message_json='{}',
            history_json='[]',
            master_data_json='[]',
        )

    # V-03：在 history 重放前仅解析并索引一次 master_data_json（O(M + H) 替代 O(H * M)）
    master_index = _build_master_data_index(master_data_json)

    # 若调用方未持久化 state_json 而传入了同会话前序 history_json，按序重放建态
    history_replayed = False
    for old in history:
        e['validate_spot_message'](old)
        if (str(old['conversation_id']) != str(message['conversation_id'])
                or (old.get('source_account_id') and message.get('source_account_id')
                    and old['source_account_id'] != message['source_account_id'])):
            raise ValueError('CROSS_CONVERSATION_HISTORY')
        if str(old['message_id']) == str(message['message_id']):
            continue
        if (str(old['message_id']) not in state.get('seen_message_ids', [])
                and str(old['message_id']) not in (state.get('message_quote_links') or {})):
            replayed = e['process_spot_message'](old, state, product_resolver=_product_resolver(master_index, old, replay=True))
            state = _enrich_with_master_data(replayed, master_data_json, master_index=master_index)['state']
            history_replayed = True

    history = scope_history(history, 'spot', state)
    can_transcribe = images_present and _is_spot_llm_enabled(message) and _effective_vision(message) != 'off'
    scoped, reason = message_scope(message, 'spot', images_present=can_transcribe, state=state)
    if (reason == 'MEDIA_CAPTION' and message.get('content_type') == 'image'
            and not strip_media_placeholders(message.get('raw_text'))):
        # 声明为图片且只有占位符：与空正文纯图同路，保留 IMAGE_ORIGINAL_MISSING / IMAGE_SKIPPED 诊断。
        # text/mixed 的纯占位仍按「混合图文缺实际附件整条忽略」处理。
        scoped, reason = dict(message, raw_text='',
                              source_raw_text=message.get('source_raw_text', message.get('raw_text') or '')), ''
    if reason:
        # 仍经过原归约器的会话与重复消息校验，不进入补名、OCR 或模型。
        out = e['process_spot_message'](message, state)
        out['entity_lookup_requests'] = []
        packed = _spot_output_pack(out)
        return dict(packed, fast='yes', image_mode='no', message_json='{}', history_json='[]',
                    master_data_json='[]', security_base_state_json=packed['state_json'])
    message = scope_reply(scoped, 'spot')
    units = e['conversation_plan'](message, 'spot')
    # 先验证同会话历史，再在工作流内解析短称。宿主只提供候选，不得改变上一轮状态。
    message.pop('_spot_reference_risk', None)
    reference_risk = None
    ref_mutated = False
    if (not _is_image_message(message) and message['message_id'] not in state.get('seen_message_ids', ())
            and len(units) == 1 and not units[0].get('members')
            and message['message_id'] not in (state.get('message_quote_links') or {})):
        next_state, reference_risk = prepare_reference(message, state, _reference_candidates(master_index), history)
        ref_mutated = next_state is not state
        state = next_state
    message.pop('preceding_private_messages', None)
    if reference_risk:
        message['_spot_reference_risk'] = reference_risk

    # process_spot_message 与 _image_issue_output 均会在内部深拷贝 state，无需在此额外 deepcopy。
    # 未发生 history 重放或短称前态修改时直接复用已过上限检查的 state_json，避免重复序列化。
    _pre_state_cache: list[str] = []

    def _pre_turn_state_json() -> str:
        if not _pre_state_cache:
            if (raw_state_reusable and not history_replayed and not ref_mutated
                    and raw_state_bd == state.get('business_date')):
                _pre_state_cache.append(state_json)
            else:
                _pre_state_cache.append(_ensure_state_under_limit(state, max_chars=72000))
        return _pre_state_cache[0]

    def _safe_spot_passthrough(val, kind: str, fallback: str = '[]') -> str:
        try:
            return pack_workflow_field(val, kind)
        except ValueError:
            return fallback

    def _master_wire_json(*, for_slow: bool) -> str:
        if isinstance(master_data_json, str) and len(master_data_json) <= 74999:
            return master_data_json or '[]'
        if not for_slow:
            return ''
        return _safe_spot_passthrough('[]' if master_data_json in (None, '') else master_data_json, 'master', '[]')

    kind = message.get('content_type', 'text')
    raw = str(message.get('raw_text') or '')
    has_pic_tag = bool(re.search(r'\[/pic/[^\]]+\]', raw, re.I))
    mid_str = str(message.get('message_id', ''))
    ocr_transcript = message.get('ocr_text_normalized') or message.get('transcription')
    has_valid_ocr = bool(
        message.get('ocr_status') == 'ok'
        and isinstance(ocr_transcript, str)
        and strip_media_placeholders(ocr_transcript)
    )
    if has_valid_ocr and not raw.strip():
        message = dict(message, raw_text=ocr_transcript.strip())
        raw = message['raw_text']
    msg_json_str = pack_workflow_field(message, 'message')
    is_image_msg = (kind in ('image', 'mixed') or has_pic_tag) and not (has_valid_ocr and not images_present)
    llm_enabled = _is_spot_llm_enabled(message)
    vision = 'off' if not llm_enabled else _effective_vision(message)

    def _pack_fast(out_obj: dict) -> dict:
        out_obj = _enrich_with_master_data(out_obj, master_data_json, master_index=master_index)
        add_reference_risk(out_obj, reference_risk)
        out_obj = _apply_spot_canonical_enrichment(out_obj, message)
        out_obj['entity_lookup_requests'] = _build_spot_entity_lookup_requests(out_obj, message)
        packed_obj = _spot_output_pack(out_obj)
        return dict(
            packed_obj,
            fast='yes',
            image_mode='no',
            security_base_state_json=_pre_turn_state_json(),
            message_json=msg_json_str,
            history_json='[]',
            master_data_json=_master_wire_json(for_slow=False),
        )

    def _pack_needs_llm(out_obj: dict) -> dict:
        # 既有回归测试（如 test_spot_reoffer_receipt_evidence / test_review_batch1_security_and_dsl /
        # test_spot_bond_workflow）在 fast='no' 时仍会读取 result_json / current_results_json /
        # message_analysis_json，因此保留 _spot_output_pack，仅避免重复构建无读者 entity_lookup_requests。
        out_obj.setdefault('entity_lookup_requests', [])
        packed_obj = _spot_output_pack(out_obj)
        return dict(
            packed_obj,
            fast='no',
            image_mode='no',
            security_base_state_json=_pre_turn_state_json(),
            message_json=msg_json_str,
            history_json=_safe_spot_passthrough(history[-16:], 'history', '[]') if history else '[]',
            master_data_json=_master_wire_json(for_slow=True),
        )

    # 关闭视觉（vision=off 或行内无视觉模型）：有图也不进 OCR，工作流必须成功。
    # 纯图仍保留 IMAGE_SKIPPED 诊断。带图片占位的文案已由 message_scope 整条忽略。
    if is_image_msg and vision == 'off' and mid_str not in state.get('seen_message_ids', []):
        if not _strip_image_placeholders(raw):
            return _pack_fast(_image_issue_output(
                e, message, state, 'IMAGE_SKIPPED',
                '视觉识别已关闭（vision=off），图片未进入 OCR，需人工查看原图',
            ))
        out = e['process_spot_message'](message, state, _units=units, product_resolver=_product_resolver(master_index, message))
        _add_notice(out, 'IMAGE_SKIPPED', message)
        out = _enrich_with_master_data(out, master_data_json, master_index=master_index)
        add_reference_risk(out, reference_risk)
        needs_llm = bool(llm_enabled and out.get('message_analysis', {}).get('needs_llm_fallback'))
        if needs_llm:
            return _pack_needs_llm(out)
        out = _apply_spot_canonical_enrichment(out, message)
        out['entity_lookup_requests'] = _build_spot_entity_lookup_requests(out, message)
        packed = _spot_output_pack(out)
        return dict(
            packed,
            fast='yes',
            image_mode='no',
            security_base_state_json=_pre_turn_state_json(),
            message_json=msg_json_str,
            history_json='[]',
            master_data_json=_master_wire_json(for_slow=False),
        )

    # 若是带原图的图像消息，进入 Qwen Vision OCR 支路
    if is_image_msg and images_present:
        pre_turn_state_str = _pre_turn_state_json()
        return {
            'fast': 'no',
            'image_mode': 'yes',
            'security_base_state_json': pre_turn_state_str,
            'result_json': '{}',
            'state_json': pre_turn_state_str,
            'processing_status': '',
            'message_json': msg_json_str,
            'history_json': _safe_spot_passthrough(history[-16:], 'history', '[]') if history else '[]',
            'master_data_json': _master_wire_json(for_slow=True),
            'quote_results_json': '[]',
            'current_results_json': '[]',
            'amendment_results_json': '[]',
            'deal_results_json': '[]',
            'business_records_json': '[]',
            'message_analysis_json': '{}',
            'entity_lookup_requests_json': '[]',
        }

    # 图文类型或含图片占位符但缺失原图字节时，对齐 context_workflow 显式标记 IMAGE_ORIGINAL_MISSING + needs_clarification，禁止静默当 CHAT 放行
    if is_image_msg and not images_present and mid_str not in state.get('seen_message_ids', []):
        return _pack_fast(_image_issue_output(
            e, message, state, 'IMAGE_ORIGINAL_MISSING',
            '图片原件缺失（IMAGE_ORIGINAL_MISSING），需补传原图或人工核对',
        ))

    out = e['process_spot_message'](message, state, _units=units, product_resolver=_product_resolver(master_index, message))
    out = _enrich_with_master_data(out, master_data_json, master_index=master_index)
    add_reference_risk(out, reference_risk)
    needs_llm = bool(llm_enabled and out.get('message_analysis', {}).get('needs_llm_fallback'))
    if needs_llm:
        return _pack_needs_llm(out)
    out = _apply_spot_canonical_enrichment(out, message)
    out['entity_lookup_requests'] = _build_spot_entity_lookup_requests(out, message)
    packed = _spot_output_pack(out)
    return dict(
        packed,
        fast='yes',
        image_mode='no',
        security_base_state_json=_pre_turn_state_json(),
        message_json=msg_json_str,
        history_json='[]',
        master_data_json=_master_wire_json(for_slow=False),
    )


def finalize_spot_context(
    model_output: str,
    message_json: str,
    state_json: str,
    master_data_json: str = '[]',
    security_base_state_json: str = '',
) -> dict:
    e = _spot_engine()
    message = loads_workflow_field(message_json, 'message')
    master_data_json = _unpack_master_data_field(master_data_json)
    loaded_state = e['load_spot_state'](state_json, message)
    security_base_state = (
        e['load_spot_state'](security_base_state_json, message)
        if security_base_state_json
        else copy.deepcopy(loaded_state)
    )
    # 若 loaded_state 已包含 pre 阶段预演记录，从本轮前的干净前态 security_base_state 正式归约，避免重复累计版本
    base_state = (
        copy.deepcopy(security_base_state)
        if str(message.get('message_id', '')) in (loaded_state.get('seen_message_ids') or [])
        else loaded_state
    )

    parsed_model = {}
    llm_invoked = bool(isinstance(model_output, str) and model_output.strip())
    if model_output:
        try:
            raw_m = _unwrap_spot_model_json_text(model_output) if isinstance(model_output, str) else model_output
            parsed_model = json.loads(raw_m) if isinstance(raw_m, str) else (raw_m or {})
        except (ValueError, TypeError):
            parsed_model = {}

    sec = _spot_security_scan({
        'message': message,
        'raw_model_output': model_output,
        'model_output': parsed_model,
    })
    if sec['verdict'] == 'block':
        return _security_spot_output(message, security_base_state, sec)

    scoped, reason = message_scope(message, 'spot', state=base_state)
    if reason:
        return _spot_output_pack(e['process_spot_message'](message, base_state))
    message = scope_reply(scoped, 'spot')

    # 运行证据绑定上下文状态归约，并融合真实大模型提取且通过八道零恶化仲裁门控校验的要素
    master_index = _build_master_data_index(master_data_json)
    llm_enabled = _is_spot_llm_enabled(message)
    # 只按原文复现前置句界。业务模型不具备拆分、合并、重排原文的权限。
    units = e['conversation_plan'](message, 'spot')
    out = e['process_spot_message'](message, base_state, _units=units,
                                    product_resolver=_product_resolver(master_index, message))
    raw_text = str(message.get('raw_text') or '')
    msg_dir = _effective_workflow_direction(message, out.get('state'))
    if not llm_enabled:
        llm_invoked = False
    analysis_obj = out.get('message_analysis') or {}
    quote_list = out.get('quote_results') or []
    masked_numeric_source = _mask_spot_text_for_numeric_evidence(
        raw_text,
        out['state'],
        e,
        analysis=analysis_obj,
        quote_results=quote_list,
    )
    model_events = parsed_model.get('events') if isinstance(parsed_model, dict) else None
    events = [ev for ev in model_events if isinstance(ev, dict)] if isinstance(model_events, list) else []
    applied_events = set()
    is_withdraw_or_cancel = bool(
        re.search(r'\[\s*withdraw\s+msg\s*\]', raw_text, re.I)
        or 'CANCEL' in (out.get('message_intents') or [])
        or 'DEAL' in (out.get('message_intents') or [])
        or out.get('deal_results')
    )
    # 确定性门闩已判定为疑问/在位/未知数字/多券孤立尾数/成交锁定/撤回撤单的消息，或关闭大模型开关时，模型事件不得补槽
    patch_allowed = bool(
        llm_enabled
        and not is_withdraw_or_cancel
        and analysis_obj.get('llm_patch_allowed', True)
    )
    if patch_allowed and events:
        rule_tids = [str(x) for x in (analysis_obj.get('target_inquiry_ids') or []) if x]
        closed_statuses = frozenset({'filled', 'cancelled', 'withdrawn', 'expired'})
        forbidden_ev_intents = frozenset({'CANCEL', 'CHAT', 'DEAL', 'DEAL_REPORT'})
        field_aliases = {
            'our_yield_pct': 'yield_pct',
            'our_volume_wan': 'volume_wan',
        }
        for event_index, ev in enumerate(events):
            ev_intent = str(ev.get('intent') or '').strip().upper()
            if ev_intent in forbidden_ev_intents:
                continue
            tid = _spot_model_inquiry(str(ev.get('target_inquiry_id') or '').strip(), base_state)
            if tid is None:
                continue
            raw_fields = ev.get('fields') or {}
            if not isinstance(raw_fields, dict):
                continue
            fields: dict = {}
            for raw_fk, raw_fv in raw_fields.items():
                canon_fk = field_aliases.get(raw_fk, raw_fk)
                if raw_fv is not None or canon_fk not in fields:
                    fields[canon_fk] = raw_fv

            target_inqs = []
            if rule_tids:
                if tid:
                    if tid in rule_tids:
                        target_inqs = [inq for inq in out['state'].get('inquiries', []) if inq['inquiry_id'] == tid]
                elif len(rule_tids) == 1:
                    only_id = rule_tids[0]
                    target_inqs = [inq for inq in out['state'].get('inquiries', []) if inq['inquiry_id'] == only_id]
            else:
                if tid:
                    target_inqs = [inq for inq in out['state'].get('inquiries', []) if inq['inquiry_id'] == tid]
                else:
                    ev_code = str(fields.get('bond_code') or '').strip().split('.')[0]
                    ev_name = str(fields.get('bond_name') or '').strip()
                    if ev_code or ev_name:
                        matched_active = [
                            inq for inq in out['state'].get('inquiries', [])
                            if str(inq.get('status') or '') not in closed_statuses
                            and (
                                (ev_code and str(inq.get('fields', {}).get('bond_code') or '').split('.')[0] == ev_code)
                                or (ev_name and str(inq.get('fields', {}).get('bond_name') or '') == ev_name)
                            )
                        ]
                        if len(matched_active) == 1:
                            target_inqs = matched_active

            for inq in target_inqs:
                if (str(inq.get('status') or '') in closed_statuses or inq.get('deal_locked')
                        or (inq.get('fields') or {}).get('our_direction_source') == 'default_bid'
                        or message.get('source_text_complete') is False):
                    continue
                scoped = _spot_target_line(raw_text, inq['fields'])
                if (not scoped or len(set(rule_tids)) > 1 or e['CONDITIONAL_RE'].search(scoped)
                        or e['ACK_CTX_NEGATION_RE'].search(scoped) or out.get('issues')):
                    continue
                # 目标即使由询价号命中，也须满足本轮明示的券码和市场。
                cur_code, cur_mkt = bond_code_parts(inq['fields'].get('bond_code'), inq['fields'].get('market'))
                ev_code, ev_mkt = bond_code_parts(fields.get('bond_code'), fields.get('market'))
                if ((cur_code and ev_code and cur_code != ev_code) or (cur_mkt and ev_mkt and cur_mkt != ev_mkt)
                        or (ev_mkt and fields.get('market') and str(fields['market']).upper() != ev_mkt)):
                    continue
                mutated = False
                for fk, fv in fields.items():
                    if fv is None or inq['fields'].get(fk) is not None:
                        continue
                    # 发言方单侧写槽硬门控（G2）：对手发言严禁写入我方量/我方户名/交割；我方发言严禁改写对手价量
                    if msg_dir == 'received':
                        if fk in ('volume_wan', 'our_account_raw', 'settlement_raw', 'delivery_date', 'delivery_date_cn'):
                            continue
                        if fk == 'yield_pct' and not _has_second_person_yield_recap(
                            raw_text,
                            fv if isinstance(fv, (int, float)) and not isinstance(fv, bool) else -1.0,
                            inq['fields'].get('our_direction'),
                        ):
                            continue
                    else:
                        if fk in ('counter_yield_pct', 'counter_volume_wan'):
                            continue

                    # 户名、清算、行权和标的已按原文边界、报价归属及主数据处理。
                    # 任意子串、模型推算日期或另一行数字不能再次改写这些字段。
                    if fk == 'our_direction' and fv in ('bid', 'ofr'):
                        if (quote_list or not rule_tids or '要素' in scoped
                                or not re.search(r'买|卖|收|出|(?:^|[^A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])', scoped, re.I)):
                            continue
                        # 仅当原文明确含对应方向线索时补齐缺失的 our_direction；对方发来消息时买卖词需按我方视角翻转
                        msg_dir_u = msg_dir
                        self_bid_cue, self_ofr_cue = _spot_self_direction_cues(
                            scoped, e,
                            bond_names=(fields.get('bond_name'), inq['fields'].get('bond_name')),
                            bond_codes=(fields.get('bond_code'), inq['fields'].get('bond_code')),
                        )
                        if msg_dir_u == 'received':
                            # 对手说 "出/ofr/卖/给你" -> 我方是 bid；对手说 "收/bid/买/点/tkn" -> 我方是 ofr
                            bid_cue, ofr_cue = self_ofr_cue, self_bid_cue
                        else:
                            bid_cue, ofr_cue = self_bid_cue, self_ofr_cue
                        if (fv == 'bid' and bid_cue and not ofr_cue) or (fv == 'ofr' and ofr_cue and not bid_cue):
                            inq['fields'][fk] = fv
                            mutated = True
                    elif fk in ('yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan'):
                        if '\n' in raw_text.strip():
                            continue
                        if isinstance(fv, bool) or not isinstance(fv, (int, float)):
                            continue
                        try:
                            f_num = float(fv)
                        except (ValueError, TypeError, OverflowError):
                            continue
                        if not math.isfinite(f_num):
                            continue
                        if fk in ('yield_pct', 'counter_yield_pct'):
                            if _unique_yield_evidence(f_num, masked_numeric_source):
                                inq['fields'][fk] = f_num
                                mutated = True
                        else:
                            if _volume_has_valid_evidence(f_num, masked_numeric_source):
                                inq['fields'][fk] = f_num
                                mutated = True
                if mutated:
                    applied_events.add(event_index)
                    if inq['fields'].get('volume_wan') is not None:
                        filled_v = float(inq['fields'].get('filled_volume_wan') or 0.0)
                        inq['fields']['remaining_volume_wan'] = max(0.0, float(inq['fields']['volume_wan']) - filled_v)
                    if 'enrich_delivery_date_fields' in e:
                        e['enrich_delivery_date_fields'](inq['fields'], message.get('message_time'))
                    if '_enrich_inquiry_bid_ofr_highlight' in e:
                        e['_enrich_inquiry_bid_ofr_highlight'](inq)
                    for list_key in ('current_results', 'final_results', 'message_items'):
                        for item in out.get(list_key, []):
                            if isinstance(item, dict) and item.get('inquiry_id') == inq['inquiry_id'] and 'fields' in item:
                                item['fields'] = copy.deepcopy(inq['fields'])

    if applied_events:
        if 'build_business_records' in e:
            out['business_records'] = e['build_business_records'](out['state'])
        else:
            inq_by_id = {inq['inquiry_id']: inq for inq in out['state'].get('inquiries', [])}
            for rec in out.get('business_records', []):
                if rec.get('inquiry_id') in inq_by_id:
                    rec['fields'] = copy.deepcopy(inq_by_id[rec['inquiry_id']]['fields'])

    if llm_invoked:
        out.setdefault('message_analysis', {})['llm_invoked'] = True
        out['message_analysis']['llm_event_count'] = len(applied_events)
        out['message_analysis']['llm_patch_applied'] = bool(applied_events)
    if message.get('ocr_status') == 'ok' and message.get('ocr_text_normalized'):
        ma = out.setdefault('message_analysis', {})
        ma['ocr_text_raw'] = message.get('ocr_text_raw') or ''
        ma['ocr_text_normalized'] = message.get('ocr_text_normalized') or ''
        ma['transcription'] = message.get('transcription') or ma['ocr_text_normalized']
        mid_k = str(message.get('message_id') or '')
        src_map = (out.get('state') or {}).get('sources')
        if mid_k and isinstance(src_map, dict) and isinstance(src_map.get(mid_k), dict):
            src_map[mid_k]['ocr_text_raw'] = ma['ocr_text_raw']
            src_map[mid_k]['ocr_text_normalized'] = ma['ocr_text_normalized']
            src_map[mid_k]['transcription'] = ma['transcription']
            # 追溯时保留含占位符的收发原文，业务依据仍使用移除文件名后拼接的文本。
            if 'source_raw_text' in message:
                src_map[mid_k]['source_raw_text'] = message['source_raw_text']
    if message.get('ocr_status') == 'failed':
        # 视觉开启但转录失败：文字照常解析，图片内容未知，需人工查看
        ocr_issue = {'message_id': str(message.get('message_id', '')), 'code': 'OCR_FAILED'}
        if ocr_issue not in out.setdefault('issues', []):
            out['issues'].append(ocr_issue)
            out['state'].setdefault('issues', []).append(ocr_issue)
        out['processing_status'] = 'needs_clarification'
    elif _is_image_message(message) and _effective_vision(message) == 'off':
        _add_notice(out, 'IMAGE_SKIPPED', message)
    llm_entity_hints = (
        parsed_model.get('entity_type_hints')
        if isinstance(parsed_model, dict) and isinstance(parsed_model.get('entity_type_hints'), list)
        else []
    )
    out = _enrich_with_master_data(out, master_data_json, master_index=master_index)
    add_reference_risk(out, message.get('_spot_reference_risk'))
    out = _apply_spot_canonical_enrichment(out, message)
    out['entity_lookup_requests'] = _build_spot_entity_lookup_requests(out, message, llm_hints=llm_entity_hints)
    return _spot_output_pack(out, candidate_event_count=len(events) if llm_invoked else None)
