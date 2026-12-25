"""现券工作流数值证据屏蔽、图片消息处理与 Prompt 视图裁剪。"""
from __future__ import annotations

import copy
import json
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.message_scope import message_scope, scope_history, scope_reply, strip_media_placeholders
    from huaxia.workflow_wire import loads_workflow_field, loads_workflow_object, pack_workflow_field
    from huaxia.spot_workflow.enrichment import (
        _compact_spot_json, _security_spot_output, _spot_engine, _spot_ocr_normalization_trace,
        _spot_output_pack, _spot_security_scan, _unwrap_spot_model_json_text,
    )

def _unique_yield_evidence(value, text):
    """补收益率时排除日期、编号、未标单位的整数以及同句无法归属的多个价。"""
    engine = _spot_engine()
    # 被询侧的价只属于对方，即使直调合并节点，也不能把同一区间的数再填到本方。
    text = engine['_ASK_OFR_PRICE'].sub(' ', engine['_ASK_BID_PRICE'].sub(' ', text))
    text = engine['_PROTECTED_NUMBER'].sub(' ', text)
    spans, rejected = engine['amount_expression_spans'](text, domain='spot')
    if rejected:
        return False
    for a, b, *_ in reversed(spans):
        text = text[:a] + ' ' + text[b:]
    if not 0.3 <= value <= 15 or not _numeric_token_in_masked_text(value, text):
        return False
    rates = set()
    for match in re.finditer(r'(?<![\d.])(\d{1,2}(?:\.\d+)?)([ \t]*[%％])?(?![\d.])', text):
        number = match[1]
        if '.' not in number and not match[2]:
            continue
        if re.match(r'\s*(?:万|亿|号|年|月|日|天|[YyDdWwKk])', text[match.end():]):
            continue
        candidate = float(number)
        if 0.3 <= candidate <= 15:
            rates.add(candidate)
    return rates == {value}


def _is_spot_llm_enabled(message: dict) -> bool:
    raw = message.get('llm_enabled') if isinstance(message, dict) else None
    if raw is None:
        return True
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)):
        return bool(raw)
    return str(raw).strip().lower() not in ('0', 'false', 'no', 'off', 'disabled')


def _mask_spot_text_for_numeric_evidence(
    raw_text: str,
    state: dict,
    e: dict,
    *,
    analysis: dict | None = None,
    quote_results: list | None = None,
) -> str:
    """遮罩格式化行情行、已消费尾数简写、交割日期、期限、券码、时间戳、已知债券简称/别名及产品账户号，严防子串或已消费数字被误认作残余价量证据。"""
    norm_fn = e.get('norm_spot_text')
    s = norm_fn(raw_text) if norm_fn is not None else str(raw_text or '')
    if quote_results:
        parse_mq = e.get('parse_market_quotes')
        for q in quote_results:
            if not isinstance(q, dict):
                continue
            ev_txt = q.get('evidence_text') or (q.get('fields') or {}).get('evidence_text')
            if isinstance(ev_txt, str) and ev_txt.strip():
                norm_ev = norm_fn(ev_txt) if norm_fn is not None else ev_txt
                if norm_ev.strip():
                    s = s.replace(norm_ev.strip(), ' ')
        kept_lines: list[str] = []
        for ln in s.splitlines():
            ln_str = ln.strip()
            if not ln_str:
                kept_lines.append('')
                continue
            is_board_line = bool(re.search(r'中债|中证|(?<!中证)估值\s*[:：]|票面|久期\s*[:：]|发行(?:量|规模)', ln_str))
            if not is_board_line and callable(parse_mq):
                try:
                    mq_res = parse_mq(ln_str)
                    is_board_line = bool(mq_res[0]) if isinstance(mq_res, tuple) else bool(mq_res)
                except Exception:
                    is_board_line = False
            kept_lines.append(' ' if is_board_line else ln)
        s = '\n'.join(kept_lines)
    for regex_key in ('SETTLEMENT_DATE_TOKEN_RE', 'SETTLEMENT_TOKEN_RE', 'TENOR_TOKEN_RE', 'BOND_CODE_FULL_RE'):
        rx = e.get(regex_key)
        if rx is not None:
            s = rx.sub(' ', s)
    # 遮罩日期、时钟时间戳与长托管账号
    s = re.sub(r'\b\d{4}[-/]\d{1,2}[-/]\d{1,2}\b|\b\d{1,2}:\d{2}(?::\d{2})?\b|\b\d{10,16}\b', ' ', s)
    # 遮罩原文新提取债券代码/简称跨度（如 "24河钢股MTN001" 中的 24 与 001）
    extract_bond_fn = e.get('_extract_new_bond_from_line')
    if extract_bond_fn is not None:
        masked_lines = []
        for ln in s.splitlines():
            _, _, _, spans = extract_bond_fn(ln)
            # 同行并列多只券时，不能让后续券名里的期次落入模型补量或收益率证据。
            name_matches = e.get('_bond_name_matches')
            if name_matches and e.get('NEW_BOND_NAME_RE'):
                spans.extend(m.span() for m in name_matches(ln, e['NEW_BOND_NAME_RE']))
            chars = list(ln)
            for a, b in spans:
                for idx in range(max(0, a), min(len(chars), b)):
                    chars[idx] = ' '
            masked_lines.append(''.join(chars))
        s = '\n'.join(masked_lines)

    # 遮罩会话已知债券代码、简称、别名及已识别产品账户原名
    known_tokens: set[str] = set()
    for anc in (state.get('bond_anchors') or {}).values():
        if not isinstance(anc, dict):
            continue
        for k in ('bond_code', 'bond_name'):
            val = anc.get(k)
            if isinstance(val, str) and len(val.strip()) >= 2:
                known_tokens.add(val.strip())
        for al in (anc.get('aliases') or []):
            if isinstance(al, str) and len(al.strip()) >= 2 and (not al.strip().isdigit() or len(al.strip()) >= 6):
                known_tokens.add(al.strip())
    for arr_key in ('inquiries', 'quotes', 'deals'):
        for item in (state.get(arr_key) or []):
            f = item.get('fields') if isinstance(item, dict) else None
            if not isinstance(f, dict):
                continue
            for k in ('bond_code', 'bond_name', 'our_account_raw'):
                val = f.get(k)
                if isinstance(val, str) and len(val.strip()) >= 2:
                    known_tokens.add(val.strip())
    for tok in sorted(known_tokens, key=len, reverse=True):
        s = s.replace(tok, ' ')

    # 遮罩信托/资管产品户名及通用 "<名称><数字>号"（如 "汇鑫63号"、"XX63号" 中的 63）
    acc_re = e.get('ACCOUNT_KEYWORDS_RE')
    if acc_re is not None:
        s = acc_re.sub(' ', s)
    s = re.sub(r'[A-Za-z\u4e00-\u9fff][A-Za-z0-9\u4e00-\u9fff\-（）()]{0,18}?\d+\s*号', ' ', s)
    # 遮罩本轮已被规则消费的价格尾数简写 token（如 R175 "80 bid" 中已解析为 2.80% 的 "80"），防止模型复用于数量槽
    for sh in ((analysis or {}).get('shorthand_recognitions') or []):
        if not isinstance(sh, dict):
            continue
        rtok = str(sh.get('raw_token') or '').strip()
        if rtok:
            s = re.sub(rf'(?<![0-9.]){re.escape(rtok)}(?![0-9.])', ' ', s)
    # 千分位由金额解析器验证。直接删除数字间的逗号会把“2.18，500万”拼错。
    return e['_PROTECTED_NUMBER'].sub(' ', s)


def _volume_has_valid_evidence(f_num: float, masked_text: str) -> bool:
    """模型只能补入唯一可核对的数量。带明确单位的正数放行，无单位小整数仍禁作数量。"""
    if f_num <= 0.0 or f_num > 500000.0:
        return False
    engine = _spot_engine()
    text = re.sub(r'(?<![A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])', ' ', masked_text, flags=re.I)
    if '净价' in text or '全价' in text:
        cash = engine['extract_price_form_token'](text)
        if cash:
            a, b = cash['span']
            text = text[:a] + ' ' + text[b:]
    spans, rejected = engine['amount_expression_spans'](text, domain='spot')
    if rejected:
        return False
    amounts = {n for _, _, n, _ in spans}
    for a, b, *_ in reversed(spans):
        text = text[:a] + ' ' + text[b:]
    for match in re.finditer(
        r'(?<![0-9A-Za-z.])((?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)(?:\s*(千))?(?![0-9A-Za-z.%])',
        text, re.I,
    ):
        number, unit = match.groups()
        number = number.replace(',', '')
        if not unit and float(number) < 100:
            continue
        amount = float(number) * 100 if unit == '千' else engine['parse_single_volume'](match[0])
        if amount is not None and 0.0 < amount <= 500000:
            amounts.add(amount)
    return amounts == {f_num}


def _has_second_person_yield_recap(raw_text: str, f_num: float, our_direction: str | None) -> bool:
    """仅当对手/经纪商显式复述我方挂单如 '你Bid2.64' / '你ofr 2.15' 且方向与询价单我方方向一致时放行。"""
    d = str(our_direction or '').strip().lower()
    if d not in ('bid', 'ofr'):
        return False
    tok = f'{float(f_num):g}'
    if 'e' in tok or 'E' in tok:
        tok = format(float(f_num), 'f').rstrip('0').rstrip('.')
    return bool(re.search(rf'你\s*{re.escape(d)}\s*[:：]?\s*0*{re.escape(tok)}0*(?![0-9.])', raw_text, re.I))


def _numeric_token_in_masked_text(fv: int | float, masked_text: str) -> bool:
    val = float(fv)
    tok = f'{val:g}'
    if 'e' in tok or 'E' in tok:
        tok = format(val, 'f').rstrip('0').rstrip('.')
    if '.' in tok:
        pattern = rf'(?<![0-9.])0*{re.escape(tok)}0*(?![0-9.])'
    else:
        pattern = rf'(?<![0-9.])0*{re.escape(tok)}(?:\.0+)?(?![0-9.])'
    return bool(re.search(pattern, masked_text))


def _strip_image_placeholders(raw: str) -> str:
    return re.sub(r'\[/(?:pic|face)/[^\]]+\]', '', str(raw or '')).strip()


def _effective_vision(message: dict) -> str:
    """消息级视觉开关：on / off / auto（缺省 auto）。接收服务会把 SPOT_VISION 或请求里的 vision 写进 message_json。"""
    if str(message.get('vision_mode') or '').strip().lower() == 'off':
        return 'off'
    v = str(message.get('vision') or message.get('vision_mode') or 'auto').strip().lower()
    return v if v in ('on', 'off', 'auto') else 'auto'


def _is_image_message(message: dict) -> bool:
    return message.get('content_type') in ('image', 'mixed') or bool(
        re.search(r'\[/pic/[^\]]+\]', str(message.get('raw_text') or ''), re.I)
    )


def _add_notice(out: dict, code: str, message: dict) -> None:
    ma = out.setdefault('message_analysis', {})
    notices = ma.setdefault('notices', [])
    item = {'message_id': str(message.get('message_id', '')), 'code': code}
    if item not in notices:
        notices.append(item)


def _image_issue_output(e: dict, message: dict, pre_turn_state: dict, code: str, reason: str) -> dict:
    """图片类问题（原图缺失 / 关闭视觉跳过 / 转录失败）且没有可解析文字时：记录本轮消息与问题，needs_clarification，绝不静默当寒暄。"""
    mid_str = str(message.get('message_id', ''))
    raw = str(message.get('raw_text') or '')
    new_state = copy.deepcopy(pre_turn_state)
    if mid_str not in new_state.get('seen_message_ids', []):
        new_state['turn_seq'] = int(new_state.get('turn_seq', 0)) + 1
        if '_expire_stale_inquiries' in e:
            e['_expire_stale_inquiries'](new_state, message)
        new_state.setdefault('seen_message_ids', []).append(mid_str)
        new_state.setdefault('sources', {})[mid_str] = {
            'message_id': mid_str,
            'sender_id': message.get('sender_id'),
            'message_direction': message.get('message_direction'),
            'message_time': message.get('message_time'),
            'raw_text': raw[:500],
        }
        new_state['version'] = int(new_state.get('version', 0)) + 1
    issue = {'message_id': mid_str, 'code': code}
    new_state.setdefault('issues', []).append(issue)
    if '_compact_spot_state' in e:
        e['_compact_spot_state'](new_state, current_mid=mid_str, for_wire=False)
    out = e['_format_spot_output'](
        new_state,
        message,
        processing_status='needs_clarification',
        intents=[],
        quote_results=[],
        fuzzy_results=[],
        amendment_results=[],
        deal_results=[],
        message_items=[],
        shorthands=[],
        issues=[issue],
        attr_level='UNRESOLVED',
        attr_reason=reason,
        target_inquiry_ids=[],
        target_quote_ids=[],
        target_fuzzy_inquiry_ids=[],
    )
    out['message_analysis']['needs_llm_fallback'] = False
    out['message_analysis']['llm_patch_allowed'] = False
    out['entity_lookup_requests'] = []
    return out


def _spot_prompt_ref(value: str) -> str:
    """去掉会话键产生的随机前缀差异，保留业务实体的种类和顺序。"""
    return re.sub(r'^([a-z]{1,12})-[0-9a-f]{6,8}-(\d{4,})$', r'\1-local-\2', value)


def _spot_model_view(payload: dict) -> dict:
    """仅对送模型的标识做等价映射，原消息、引用和状态仍按真实主键保存。"""
    messages = {}

    def project(obj, field=''):
        if isinstance(obj, dict):
            return {key: project(obj[key], key) for key in sorted(obj)}
        if isinstance(obj, list):
            return [project(item, field) for item in obj]
        if not isinstance(obj, str) or not obj:
            return obj
        if field == 'conversation_id':
            return 'current-session'
        if field.endswith(('message_id', 'message_ids')):
            return messages.setdefault(obj, f'msg-{len(messages) + 1}')
        if field.endswith(('inquiry_id', 'quote_id', 'deal_id', 'inquiry_ids', 'quote_ids', 'deal_ids')):
            return _spot_prompt_ref(obj)
        return obj

    return project(payload)


def _spot_model_inquiry(target: str, prior: dict) -> str | None:
    if not target or '-local-' not in target:
        return target
    # 仅允许命中本会话已有的唯一询价。非法目标不允许降级成未指定目标。
    matches = [str(i['inquiry_id']) for i in prior.get('inquiries') or []
               if i.get('inquiry_id') and _spot_prompt_ref(str(i['inquiry_id'])) == target]
    return matches[0] if len(matches) == 1 else None


def prepare_spot_prompt(
    message_json: str,
    state_json: str,
    history_json: str = '[]',
    ocr_output: str = '',
    security_base_state_json: str = '',
) -> dict:
    message = loads_workflow_field(message_json, 'message')
    state = loads_workflow_object(state_json, 'state')
    original_state = loads_workflow_object(security_base_state_json, 'state') if security_base_state_json else copy.deepcopy(state)
    history = loads_workflow_field(history_json or '[]', 'history')
    # 若 state 已包含 pre 节点的预演态，回退至本轮前态 original_state 构造给大模型的因果上下文
    prompt_state = original_state if str(message.get('message_id', '')) in (state.get('seen_message_ids') or []) else state

    sec = _spot_security_scan({'message': message, 'history': history, 'ocr_output': ocr_output})
    if sec['verdict'] == 'block':
        blocked = _security_spot_output(message, original_state, sec)
        return dict(blocked, payload_json='', message_json='{}', security_blocked='yes')

    has_ocr_text = isinstance(ocr_output, str) and bool(ocr_output.strip())
    needs_ocr = _is_image_message(message) and _effective_vision(message) != 'off'
    transcription = None
    ocr_failed = False
    if has_ocr_text:
        try:
            cleaned = _unwrap_spot_model_json_text(ocr_output)
            doc = json.loads(cleaned) if isinstance(cleaned, str) else cleaned
            if not isinstance(doc, dict):
                raise ValueError('OCR_JSON_OBJECT_REQUIRED')
            raw_transcription = doc.get('transcription')
            if not isinstance(raw_transcription, str) or not strip_media_placeholders(raw_transcription):
                raise ValueError('TRANSCRIPTION_REQUIRED')
            transcription = raw_transcription.strip()
        except (ValueError, TypeError):
            ocr_failed = True
    elif needs_ocr:
        ocr_failed = True

    if not ocr_failed and transcription:
        # OCR 转录同义词归一化（0fr→ofr、6id→bid …）：只作用于转录文本，聊天原文不动；前后文本与替换明细留痕
        ocr_trace = _spot_ocr_normalization_trace(transcription)
        norm_transcription = ocr_trace['ocr_text_normalized']
        if not strip_media_placeholders(norm_transcription):
            ocr_failed = True
        else:
            transcription = norm_transcription
            message.update(ocr_trace)
            message.setdefault('source_raw_text', message.get('raw_text', ''))
            message['raw_text'] = (str(message.get('raw_text') or '') + '\n' + transcription).strip()
            message['transcription'] = transcription
            message['ocr_status'] = 'ok'

    if ocr_failed:
        # 视觉开启但转录为空/损坏/剥占位符后为空：不是提示词注入，不按安全拦截；坏转录绝不送模型。
        # 纯图保留 OCR_FAILED 诊断。图文消息交 message_scope 整条忽略，不执行残缺指令。
        message['ocr_status'] = 'failed'
        if not _strip_image_placeholders(message.get('raw_text')):
            e = _spot_engine()
            failed_out = _image_issue_output(
                e, message, original_state, 'OCR_FAILED',
                '图片转录失败（OCR_FAILED），坏转录未送模型，需人工查看原图',
            )
            packed = _spot_output_pack(failed_out)
            # security_blocked=yes 仅作为「短路直出」的路由标记，业务状态为 needs_clarification
            return dict(packed, payload_json='', message_json=pack_workflow_field(message, 'message'), security_blocked='yes')

    scoped, reason = message_scope(message, 'spot', state=prompt_state)
    if reason:
        engine = _spot_engine()
        state = engine['load_spot_state'](original_state, message)
        result = engine['_ignore_spot_turn'](state, scoped, reason)
        return dict(_spot_output_pack(result), payload_json='', message_json='{}', security_blocked='yes')
    message = scope_reply(scoped, 'spot')
    if isinstance(history, list):
        history = [
            old for old in history
            if not isinstance(old, dict) or not (
                old.get('status') in ('needs_review', 'needs_clarification', 'security_blocked')
                or old.get('processing_status') in ('needs_clarification', 'security_blocked')
            )
        ][-16:]
    history = scope_history(history, 'spot', prompt_state)
    reply_snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
    reply_ctx = message.get('reply_context') if isinstance(message.get('reply_context'), dict) else None
    # 必须在切片及模型编号映射之前定位引用。关联报价既可能是行情号，也可能是询价业务号。
    reply = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
    ref_mid = (message.get('reply_to_message_id') or reply.get('message_id') or (reply_snap or {}).get('message_id')
               or (reply_ctx or {}).get('message_id'))
    pins = {prompt_state.get('focus_inquiry_id'), prompt_state.get('focus_quote_id'), message.get('target_quote_id')}
    if ref_mid:
        pins.update((prompt_state.get('message_quote_links') or {}).get(ref_mid, ()))
    for group in ('inquiries', 'quotes', 'deals'):
        for row in (reply_ctx or {}).get(group) or ():
            if isinstance(row, dict):
                pins.update(row.get(key) for key in ('inquiry_id', 'quote_id', 'deal_id'))
    pins.discard(None)
    pins.discard('')
    for row in prompt_state.get('quotes') or ():
        if ref_mid and (ref_mid in (row.get('source_message_ids') or ())
                        or ref_mid in (row.get('source_message_id'), row.get('updated_message_id'))):
            pins.add(row['quote_id'])
    for row in prompt_state.get('inquiries') or ():
        if (row.get('business_quote_id') in pins or pins.intersection(row.get('related_quote_ids') or ())
                or (ref_mid and ref_mid in (row.get('source_message_ids') or ()))):
            pins.add(row['inquiry_id'])
    pinned_ids = {_spot_prompt_ref(str(ref)) for ref in pins}

    def prompt_window(records, limit):
        selected, recent_rows = [], []
        for row in records:
            if any(_spot_prompt_ref(str(row[k])) in pinned_ids for k in (
                'inquiry_id', 'last_inquiry_id', 'last_quote_id',
            ) if row.get(k)):
                selected.append(row)
            else:
                recent_rows.append(row)
        spare = max(0, limit - len(selected))
        return (recent_rows[-spare:] if spare else []) + selected

    _SPOT_SKIP_FIELDS = frozenset((
        'bargain_flag', 'oco_flag', 'private_quote', 'quote_divided_flag', 'price_notation',
        'security_type', 'yield_type', 'on_behalf_of_comp_id', 'counterparty_institution_from_session',
        'counter_market_message_time', 'counter_market_source_message_id', 'counter_market_quote_id',
        'our_direction_cn',
    ))

    def _slim_spot_dict(d):
        if not isinstance(d, dict):
            return d
        return {k: v for k, v in d.items() if k not in _SPOT_SKIP_FIELDS and v is not None and v != '' and v != [] and v != {}}

    payload = {
        'message': {
            k: v for k, v in (
                ('message_id', message['message_id']),
                ('conversation_id', message['conversation_id']),
                ('message_direction', message.get('message_direction')),
                ('sender_id', message.get('sender_id')),
                ('message_time', message.get('message_time')),
                ('reply_to_message_id', message.get('reply_to_message_id')),
                ('target_quote_id', message.get('target_quote_id')),
                ('raw_text', message['raw_text']),
            ) if v is not None
        },
        'focus_inquiry_id': prompt_state.get('focus_inquiry_id'),
        'focus_quote_id': prompt_state.get('focus_quote_id'),
        'active_fuzzy_inquiries': [
            {
                'fuzzy_inquiry_id': f['fuzzy_inquiry_id'],
                'status': f.get('status'),
                'fields': _slim_spot_dict(f.get('fields')),
            }
            for f in prompt_state.get('fuzzy_inquiries', [])
            if f.get('status') == 'open'
        ][-5:],
        'active_inquiries': prompt_window([
            {
                'inquiry_id': i['inquiry_id'],
                'status': i['status'],
                'version': i['version'],
                'fields': _slim_spot_dict(i['fields']),
            }
            for i in prompt_state.get('inquiries', [])
            if i.get('status') not in ('cancelled',)
        ], 8),
        'bond_anchors': prompt_window([_slim_spot_dict(a) for a in prompt_state.get('bond_anchors', {}).values()], 10),
    }
    # 被引消息：引文原文（快照优先）与被引消息已识别出的行情/询价/成交，供模型判断当前短句指向哪只券、以哪一价为锚点
    if reply_snap and str(reply_snap.get('raw_text') or '').strip():
        payload['message']['reply_snapshot'] = {
            'message_id': reply_snap.get('message_id'),
            'message_direction': reply_snap.get('message_direction'),
            'raw_text': str(reply_snap.get('raw_text') or '')[:1200],
        }
    if reply_ctx:
        payload['message']['reply_context'] = {
            k: reply_ctx.get(k)
            for k in ('message_id', 'source', 'quotes', 'inquiries', 'deals')
            if reply_ctx.get(k)
        }
    if message.get('ocr_status') == 'failed':
        payload['message']['ocr_status'] = 'failed'
    empty_keys = (
        'result_json',
        'state_json',
        'processing_status',
        'quote_results_json',
        'current_results_json',
        'amendment_results_json',
        'deal_results_json',
        'business_records_json',
        'message_analysis_json',
        'entity_lookup_requests_json',
    )
    payload = _spot_model_view(payload)
    payload_json_str = _compact_spot_json(payload)

    def _spot_tokens(text):
        # 行内模型上下文 8192：现券事件节点输入数据预算 3600 token（中文约 0.7、ASCII 约 0.3 token/字符）。
        cjk = len(re.findall('[\u4e00-\u9fff]', text))
        return int(cjk * 0.7 + (len(text) - cjk) * 0.3)

    for recent in (6, 3, 1, 0):
        if _spot_tokens(payload_json_str) <= 3600:
            break
        payload['context_truncated'] = True
        payload['bond_anchors'] = prompt_window(payload['bond_anchors'], recent)
        payload['active_inquiries'] = prompt_window(payload['active_inquiries'], recent)
        payload_json_str = _compact_spot_json(payload)
    if len(payload_json_str) >= 75000:
        # P1-05: 渐进裁剪锚点别名、钉住条目、引文与超长正文，避免大消息触发 WORKFLOW_PROMPT_TOO_LARGE
        payload['context_truncated'] = True
        for anc_row in payload.get('bond_anchors') or ():
            if isinstance(anc_row, dict) and isinstance(anc_row.get('aliases'), list):
                anc_row['aliases'] = anc_row['aliases'][:6]
        payload['bond_anchors'] = list(payload.get('bond_anchors') or ())[-4:]
        payload['active_inquiries'] = list(payload.get('active_inquiries') or ())[-4:]
        msg_obj = payload.get('message') if isinstance(payload.get('message'), dict) else {}
        if isinstance(msg_obj.get('reply_snapshot'), dict) and isinstance(msg_obj['reply_snapshot'].get('raw_text'), str):
            msg_obj['reply_snapshot']['raw_text'] = msg_obj['reply_snapshot']['raw_text'][:600]
        if isinstance(msg_obj.get('reply_context'), dict):
            for rk in ('quotes', 'inquiries', 'deals'):
                if isinstance(msg_obj['reply_context'].get(rk), list):
                    msg_obj['reply_context'][rk] = msg_obj['reply_context'][rk][:3]
        payload_json_str = _compact_spot_json(payload)
        if len(payload_json_str) >= 75000 and isinstance(msg_obj.get('raw_text'), str) and len(msg_obj['raw_text']) > 16000:
            msg_obj['raw_text'] = msg_obj['raw_text'][:16000]
            payload_json_str = _compact_spot_json(payload)
        if len(payload_json_str) >= 75000:
            payload['bond_anchors'] = []
            payload['active_inquiries'] = []
            payload['active_fuzzy_inquiries'] = []
            msg_obj.pop('reply_context', None)
            msg_obj.pop('reply_snapshot', None)
            payload_json_str = _compact_spot_json(payload)
    if len(payload_json_str) >= 75000:
        raise ValueError('WORKFLOW_PROMPT_TOO_LARGE')
    msg_out_str = pack_workflow_field(message, 'message')
    return {
        'payload_json': payload_json_str,
        'message_json': msg_out_str,
        'security_blocked': 'no',
        **{k: '' for k in empty_keys},
    }
