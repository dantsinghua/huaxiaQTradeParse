"""现券（Spot Bond）多券上下文 Dify Workflow Python3 Code 节点适配器（纯标准库）。"""
from __future__ import annotations

import copy
import json
import math
import re


def _unwrap_spot_model_json_text(raw):
    """剥离 Dify 1.18 推理模型可能附带的 <details...Thinking...</details> / <think>...</think> 前缀与代码块围栏。"""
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


def _spot_security_scan(value):
    handler = globals().get('scan_prompt_input')
    if handler is None:
        from huaxia.prompt_injection import scan_prompt_input as handler
    return handler(value)


def _spot_engine():
    if 'process_spot_message' in globals():
        return globals()
    from huaxia import spot_bond_context
    return vars(spot_bond_context)


def _spot_ocr_normalization_trace(text):
    """OCR 转录归一化留痕（Dify 代码节点内联了 huaxia/ocr_normalize.py 时直接用全局函数）。"""
    handler = globals().get('ocr_normalization_trace')
    if handler is None:
        from huaxia.ocr_normalize import ocr_normalization_trace as handler
    return handler(text)


def _compact_spot_json(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, allow_nan=False, separators=(',', ':'))


def _strip_empty_item_fields(items: list[dict], *, cap_evidence: int | None = None) -> list[dict]:
    slim = []
    for item in items:
        if not isinstance(item, dict):
            slim.append(item)
            continue
        c = copy.deepcopy(item)
        if isinstance(c.get('fields'), dict):
            c['fields'] = {k: v for k, v in c['fields'].items() if v is not None and v != []}
        if cap_evidence is not None and isinstance(c.get('evidence_text'), str) and len(c['evidence_text']) > cap_evidence:
            c['evidence_text'] = c['evidence_text'][:cap_evidence]
        slim.append(c)
    return slim


def _ensure_state_under_limit(state: dict, current_mid: str | None = None, max_chars: int = 72000) -> str:
    s_json = _compact_spot_json(state)
    if len(s_json) <= max_chars:
        return s_json
    e = _spot_engine()
    compactor = e.get('_compact_spot_state')
    if compactor is not None:
        compactor(state, current_mid=current_mid, max_chars=min(max_chars, 70000))
        s_json = _compact_spot_json(state)
    if len(s_json) > max_chars:
        raise ValueError('SPOT_ACTIVE_STATE_TOO_LARGE')
    return s_json


def _spot_output_pack(result_with_state: dict) -> dict:
    res = {k: v for k, v in result_with_state.items() if k != 'state'}
    state = result_with_state.get('state', {})
    mid_str = str(res.get('message_id') or '')
    state_json_str = _ensure_state_under_limit(state, current_mid=mid_str, max_chars=72000)

    result_json_str = _compact_spot_json(res)
    if len(result_json_str) >= 75000:
        # 第一级无损减重：仅精简冗余视图 message_items / business_records 中的 None/空数组键，绝不删改 quote_results / current_results / deal_results 核心业务字段
        res = copy.deepcopy(res)
        if isinstance(res.get('message_items'), list):
            res['message_items'] = _strip_empty_item_fields(res['message_items'], cap_evidence=80)
        if isinstance(res.get('business_records'), list):
            res['business_records'] = _strip_empty_item_fields(res['business_records'])
        result_json_str = _compact_spot_json(res)

    if len(result_json_str) >= 75000:
        # 第二级去重：超大单条批量行情下 quote_results 已完整承载全部报价，剔除 message_items 中与 quote_results 重复的副本
        qids_in_qr = {q.get('quote_id') for q in (res.get('quote_results') or []) if isinstance(q, dict) and q.get('quote_id')}
        if qids_in_qr and isinstance(res.get('message_items'), list):
            res['message_items'] = [
                it for it in res['message_items']
                if not (isinstance(it, dict) and it.get('quote_id') in qids_in_qr and not it.get('inquiry_id') and not it.get('deal_id'))
            ]
        result_json_str = _compact_spot_json(res)

    if len(result_json_str) >= 75000 and isinstance(res.get('business_records'), list):
        inqs_br = [r for r in res['business_records'] if r.get('entity_type') == 'inquiry']
        quotes_br = [r for r in res['business_records'] if r.get('entity_type') != 'inquiry'][-15:]
        res['business_records'] = [*inqs_br, *quotes_br]
        result_json_str = _compact_spot_json(res)

    if len(result_json_str) >= 75000:
        for key in ('current_results', 'final_results', 'quote_results', 'deal_results'):
            if res.get(key):
                res[key] = _strip_empty_item_fields(res[key])
        result_json_str = _compact_spot_json(res)
    if len(result_json_str) >= 75000:
        raise ValueError('SPOT_RESULT_TOO_LARGE')

    quote_results_list = res.get('quote_results', [])
    quote_results_str = _compact_spot_json(quote_results_list)
    if len(quote_results_str) >= 76000:
        quote_results_str = _compact_spot_json(_strip_empty_item_fields(quote_results_list, cap_evidence=80))

    business_records_list = res.get('business_records', [])
    business_records_str = _compact_spot_json(business_records_list)
    if len(business_records_str) >= 76000:
        business_records_str = _compact_spot_json(_strip_empty_item_fields(business_records_list))

    return {
        'result_json': result_json_str,
        'state_json': state_json_str,
        'processing_status': res.get('processing_status', 'ok'),
        'quote_results_json': quote_results_str,
        'current_results_json': _compact_spot_json(res.get('current_results', [])),
        'amendment_results_json': _compact_spot_json(res.get('amendment_results', [])),
        'deal_results_json': _compact_spot_json(res.get('deal_results', [])),
        'business_records_json': business_records_str,
        'message_analysis_json': _compact_spot_json(res.get('message_analysis', {})),
    }


def _security_spot_output(message: dict, state: dict, security: dict) -> dict:
    result = {
        'schema_version': 'spot-bond-context-1.0',
        'message_id': str(message.get('message_id', '')),
        'conversation_id': str(message.get('conversation_id', '')),
        'version': state.get('version', 0),
        'processing_status': 'security_blocked',
        'security': security,
        'message_intents': ['SECURITY_BLOCKED'],
        'message_analysis': {
            'primary_intent': 'SECURITY_BLOCKED',
            'intents': ['SECURITY_BLOCKED'],
            'target_inquiry_ids': [],
            'target_quote_ids': [],
            'attribution_level': 'NONE',
            'attribution_reason': '检测到提示词注入或非法控制字符，消息已安全隔离',
            'shorthand_recognitions': [],
            'quote_count_in_message': 0,
            'amendment_count_in_message': 0,
            'deal_count_in_message': 0,
            'needs_llm_fallback': False,
        },
        'message_items': [],
        'quote_results': [],
        'current_results': [],
        'final_results': [],
        'amendment_results': [],
        'deal_results': [],
        'business_records': [],
        'changes': [],
        'issues': [{'message_id': str(message.get('message_id', '')), 'code': 'PROMPT_INPUT_BLOCKED'}],
        'state': state,
    }
    return _spot_output_pack(result)


def _enrich_with_master_data(result_with_state: dict, master_data_json: str | list | dict) -> dict:
    """若传入标准债券主数据快照，为仅有简称无代码的记录自动补齐标准券码与市场后缀。"""
    if not master_data_json:
        return result_with_state
    master = json.loads(master_data_json) if isinstance(master_data_json, str) else master_data_json
    if isinstance(master, dict):
        raw_rows = master.get('records')
    elif isinstance(master, list):
        raw_rows = master
    else:
        return result_with_state
    if not isinstance(raw_rows, list) or not raw_rows:
        return result_with_state

    # 若包含 entity_id 多版本记录，先选最高版本再校验审核与启用状态，防止停用/未审新版被旧版覆盖复活
    latest_by_eid: dict[str, dict] = {}
    unkeyed_rows: list[dict] = []
    for row in raw_rows:
        if not isinstance(row, dict):
            continue
        eid = row.get('entity_id')
        if isinstance(eid, str) and eid.strip():
            ver = row.get('version', 0)
            ver_num = ver if (isinstance(ver, int) and not isinstance(ver, bool)) else 0
            prev = latest_by_eid.get(eid)
            prev_ver = prev.get('version', 0) if prev else -1
            prev_ver_num = prev_ver if (isinstance(prev_ver, int) and not isinstance(prev_ver, bool)) else 0
            if prev is None or ver_num >= prev_ver_num:
                latest_by_eid[eid] = row
        else:
            unkeyed_rows.append(row)

    e = _spot_engine()
    norm_name = lambda s: re.sub(r'\s+', '', str(s or '')).upper()
    by_name: dict[str, tuple[str, str | None, str]] = {}
    ambiguous_names: set[str] = set()
    by_code: dict[str, tuple[str, str | None, str]] = {}

    for row in [*unkeyed_rows, *latest_by_eid.values()]:
        if row.get('entity_type') not in (None, '', 'bond'):
            continue
        meta = row.get('metadata') if isinstance(row.get('metadata'), dict) else {}
        if row.get('reviewed') is False or meta.get('reviewed') is False:
            continue
        if row.get('active') is False or meta.get('active') is False:
            continue
        if row.get('status') not in (None, '', 'active') or meta.get('status') not in (None, '', 'active'):
            continue

        code = str(row.get('bond_code') or meta.get('bond_code') or '').strip()
        name = str(row.get('bond_name') or row.get('name') or '').strip()
        mkt = str(row.get('market') or meta.get('market') or '').strip().upper() or None
        if '.' in code:
            code_part, suffix_mkt = code.split('.', 1)
            code = code_part.strip()
            mkt = mkt or (suffix_mkt.strip().upper() or None)
        if code and not mkt and 'infer_market' in e:
            mkt = e['infer_market'](code)
        if not code:
            continue

        candidate_labels = [name] if name else []
        for alias in (row.get('aliases') or []):
            if isinstance(alias, str) and alias.strip():
                candidate_labels.append(alias.strip())
        for label in candidate_labels:
            n_key = norm_name(label)
            if not n_key or n_key in ambiguous_names:
                continue
            if n_key in by_name:
                if by_name[n_key][0] != code:
                    ambiguous_names.add(n_key)
                    del by_name[n_key]
            else:
                by_name[n_key] = (code, mkt, name or label)

        if code not in by_code:
            by_code[code] = (code, mkt, name)

    if not by_name and not by_code:
        return result_with_state

    def fill_fields(f: dict) -> None:
        if not isinstance(f, dict):
            return
        c = f.get('bond_code')
        n = norm_name(f.get('bond_name'))
        if not c and n and n not in ambiguous_names and n in by_name:
            f['bond_code'], mkt, _ = by_name[n]
            if mkt and not f.get('market'):
                f['market'] = mkt
        elif c and c in by_code:
            _, mkt, std_name = by_code[c]
            if mkt and not f.get('market'):
                f['market'] = mkt
            if std_name and not f.get('bond_name'):
                f['bond_name'] = std_name

    for arr_key in ('quote_results', 'current_results', 'final_results', 'deal_results', 'business_records', 'message_items'):
        for item in result_with_state.get(arr_key, []):
            fill_fields(item.get('fields', {}))
    for bond in (result_with_state.get('message_analysis') or {}).get('bond_mentions') or ():
        fill_fields(bond)
    for am in result_with_state.get('amendment_results', []):
        if isinstance(am, dict) and not am.get('bond_code'):
            am_n = norm_name(am.get('bond_name'))
            if am_n and am_n not in ambiguous_names and am_n in by_name:
                am['bond_code'] = by_name[am_n][0]

    state = result_with_state.get('state', {})
    for arr_key in ('quotes', 'inquiries', 'deals'):
        for item in state.get(arr_key, []):
            fill_fields(item.get('fields', {}))

    anchors = state.get('bond_anchors')
    if isinstance(anchors, dict) and anchors:
        migrated_anchors: dict[str, dict] = {}
        for old_key, anc in list(anchors.items()):
            fill_fields(anc)
            clean_c = anc.get('bond_code')
            if clean_c and 'split_code_market' in e:
                clean_c, inferred_m = e['split_code_market'](str(clean_c))
                anc['bond_code'] = clean_c
                if inferred_m and not anc.get('market'):
                    anc['market'] = inferred_m
            target_key = f'CODE:{clean_c}' if (clean_c and str(old_key).startswith('NAME:')) else old_key
            anc['bond_key'] = target_key
            if '_build_bond_aliases' in e:
                anc['aliases'] = e['_build_bond_aliases'](anc.get('bond_name'), anc.get('bond_code'))
            if 'classify_bond_category' in e:
                anc['category'] = e['classify_bond_category'](anc.get('bond_name'), anc.get('bond_code'))
            if target_key in migrated_anchors and migrated_anchors[target_key] is not anc:
                existing_anc = migrated_anchors[target_key]
                for ak, av in anc.items():
                    if av is not None and (
                        existing_anc.get(ak) is None
                        or ak in ('last_inquiry_id', 'last_quote_id', 'updated_message_id', 'turn_seq')
                    ):
                        existing_anc[ak] = av
                if '_build_bond_aliases' in e:
                    existing_anc['aliases'] = e['_build_bond_aliases'](
                        existing_anc.get('bond_name'), existing_anc.get('bond_code')
                    )
            else:
                migrated_anchors[target_key] = anc
        state['bond_anchors'] = migrated_anchors
    return result_with_state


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
    # 兼容千分位数字书写如 2,000 -> 2000
    s = re.sub(r'(?<=\d),(?=\d{3}(?![0-9]))', '', s)
    return s


def _volume_has_valid_evidence(f_num: float, masked_text: str) -> bool:
    """现券数量槽位证据门控：>=100 万可直接匹配未遮罩数字；<100 万必须带显式量级单位（万/w/千/k/千万/kw/亿/e），防止2位尾数混入数量。"""
    if f_num <= 0.0 or f_num > 500000.0:
        return False
    if f_num >= 100.0 and _numeric_token_in_masked_text(f_num, masked_text):
        return True
    unit_checks = (
        (f_num, r'(?:万|w|W)'),
        (f_num / 1000.0, r'(?:千万|kw|KW)'),
        (f_num / 100.0, r'(?:千|k|K)'),
        (f_num / 10000.0, r'(?:亿|e|E)'),
    )
    for scaled, unit_pat in unit_checks:
        if scaled <= 0:
            continue
        tok = f'{scaled:g}'
        if 'e' in tok or 'E' in tok:
            continue
        if re.search(rf'(?<![0-9.])0*{re.escape(tok)}0*\s*{unit_pat}', masked_text):
            return True
    return False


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
    v = str(message.get('vision') or 'auto').strip().lower()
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
        e['_compact_spot_state'](new_state, current_mid=mid_str)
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
    return out


def prepare_spot_context(
    message_json: str,
    state_json: str = '{}',
    history_json: str = '[]',
    images_present: bool = False,
    master_data_json: str = '[]',
) -> dict:
    e = _spot_engine()
    message = json.loads(message_json) if isinstance(message_json, str) else copy.deepcopy(message_json)
    e['validate_spot_message'](message)
    state = e['load_spot_state'](state_json, message)
    security_base_state = copy.deepcopy(state)
    history = json.loads(history_json or '[]') if isinstance(history_json, str) else list(history_json or [])
    if not isinstance(history, list):
        raise ValueError('HISTORY_ARRAY_REQUIRED')

    security = _spot_security_scan({'message': message, 'state': state, 'history': history})
    if security['verdict'] == 'block':
        sec_base_str = _ensure_state_under_limit(security_base_state, max_chars=72000)
        blocked = _security_spot_output(message, security_base_state, security)
        return dict(
            blocked,
            fast='yes',
            image_mode='no',
            security_base_state_json=sec_base_str,
            message_json='{}',
            history_json='[]',
            master_data_json='[]',
        )

    # 若调用方未持久化 state_json 而传入了同会话前序 history_json，按序重放建态
    for old in history:
        e['validate_spot_message'](old)
        if str(old['conversation_id']) != str(message['conversation_id']):
            raise ValueError('CROSS_CONVERSATION_HISTORY')
        if str(old['message_id']) == str(message['message_id']):
            continue
        if str(old['message_id']) not in state.get('seen_message_ids', []):
            replayed = e['process_spot_message'](old, state)
            state = _enrich_with_master_data(replayed, master_data_json)['state']

    # 记录处理本轮消息前的干净前态快照，供 fast='no' 支路（textprompt -> Qwen LLM -> textmerge）无重复建态使用
    pre_turn_state = copy.deepcopy(state)
    pre_turn_state_str = _ensure_state_under_limit(pre_turn_state, max_chars=72000)
    history_tail = list(history)
    history_json_str = _compact_spot_json(history_tail)
    while len(history_json_str) >= 76000 and len(history_tail) > 1:
        history_tail = history_tail[1:]
        history_json_str = _compact_spot_json(history_tail)
    master_json_str = (
        master_data_json
        if isinstance(master_data_json, str)
        else _compact_spot_json(master_data_json)
    )
    msg_json_str = _compact_spot_json(message)

    kind = message.get('content_type', 'text')
    raw = str(message.get('raw_text') or '')
    has_pic_tag = bool(re.search(r'\[/pic/[^\]]+\]', raw, re.I))
    mid_str = str(message.get('message_id', ''))
    is_image_msg = kind in ('image', 'mixed') or has_pic_tag
    llm_enabled = _is_spot_llm_enabled(message)
    vision = 'off' if not llm_enabled else _effective_vision(message)

    def _pack_fast(out_obj: dict) -> dict:
        out_obj = _enrich_with_master_data(out_obj, master_data_json)
        packed_obj = _spot_output_pack(out_obj)
        return dict(
            packed_obj,
            fast='yes',
            image_mode='no',
            security_base_state_json=pre_turn_state_str,
            message_json=msg_json_str,
            history_json=history_json_str,
            master_data_json=master_json_str,
        )

    # 关闭视觉（vision=off 或行内无视觉模型）：有图也不进 OCR，工作流必须成功。
    # 纯图片记 IMAGE_SKIPPED + needs_clarification；图文混排照常解析文字，并在 message_analysis.notices 记 IMAGE_SKIPPED。
    if is_image_msg and vision == 'off' and mid_str not in pre_turn_state.get('seen_message_ids', []):
        if not _strip_image_placeholders(raw):
            return _pack_fast(_image_issue_output(
                e, message, pre_turn_state, 'IMAGE_SKIPPED',
                '视觉识别已关闭（vision=off），图片未进入 OCR，需人工查看原图',
            ))
        out = e['process_spot_message'](message, copy.deepcopy(pre_turn_state))
        _add_notice(out, 'IMAGE_SKIPPED', message)
        out = _enrich_with_master_data(out, master_data_json)
        needs_llm = bool(llm_enabled and out.get('message_analysis', {}).get('needs_llm_fallback'))
        packed = _spot_output_pack(out)
        return dict(
            packed,
            fast='no' if needs_llm else 'yes',
            image_mode='no',
            security_base_state_json=pre_turn_state_str,
            message_json=msg_json_str,
            history_json=history_json_str,
            master_data_json=master_json_str,
        )

    # 若是带原图的图像消息，进入 Qwen Vision OCR 支路
    if is_image_msg and images_present:
        return {
            'fast': 'no',
            'image_mode': 'yes',
            'security_base_state_json': pre_turn_state_str,
            'result_json': '{}',
            'state_json': pre_turn_state_str,
            'processing_status': '',
            'message_json': msg_json_str,
            'history_json': history_json_str,
            'master_data_json': master_json_str,
            'quote_results_json': '[]',
            'current_results_json': '[]',
            'amendment_results_json': '[]',
            'deal_results_json': '[]',
            'business_records_json': '[]',
            'message_analysis_json': '{}',
        }

    # 图文类型或含图片占位符但缺失原图字节时，对齐 context_workflow 显式标记 IMAGE_ORIGINAL_MISSING + needs_clarification，禁止静默当 CHAT 放行
    if is_image_msg and not images_present and mid_str not in pre_turn_state.get('seen_message_ids', []):
        return _pack_fast(_image_issue_output(
            e, message, pre_turn_state, 'IMAGE_ORIGINAL_MISSING',
            '图片原件缺失（IMAGE_ORIGINAL_MISSING），需补传原图或人工核对',
        ))

    out = e['process_spot_message'](message, copy.deepcopy(pre_turn_state))
    out = _enrich_with_master_data(out, master_data_json)
    needs_llm = bool(llm_enabled and out.get('message_analysis', {}).get('needs_llm_fallback'))
    packed = _spot_output_pack(out)
    return dict(
        packed,
        fast='no' if needs_llm else 'yes',
        image_mode='no',
        security_base_state_json=pre_turn_state_str,
        message_json=msg_json_str,
        history_json=history_json_str,
        master_data_json=master_json_str,
    )


def prepare_spot_prompt(
    message_json: str,
    state_json: str,
    history_json: str = '[]',
    ocr_output: str = '',
    security_base_state_json: str = '',
) -> dict:
    message = json.loads(message_json)
    state = json.loads(state_json)
    original_state = json.loads(security_base_state_json) if security_base_state_json else copy.deepcopy(state)
    history = json.loads(history_json or '[]') if isinstance(history_json, str) else list(history_json or [])
    # 若 state 已包含 pre 节点的预演态，回退至本轮前态 original_state 构造给大模型的因果上下文
    prompt_state = original_state if str(message.get('message_id', '')) in (state.get('seen_message_ids') or []) else state

    sec = _spot_security_scan({'message': message, 'state': state, 'history': history, 'ocr_output': ocr_output})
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
            if not isinstance(raw_transcription, str) or not raw_transcription.strip():
                raise ValueError('TRANSCRIPTION_REQUIRED')
            transcription = raw_transcription.strip()
        except (ValueError, TypeError):
            ocr_failed = True
    elif needs_ocr:
        ocr_failed = True

    if ocr_failed:
        # 视觉开启但转录为空/损坏：不是提示词注入，不按安全拦截；坏转录绝不送模型。
        # 有文字时只用原文字继续解析并记 OCR_FAILED；纯图片直接短路返回 needs_clarification。
        message['ocr_status'] = 'failed'
        if not _strip_image_placeholders(message.get('raw_text')):
            e = _spot_engine()
            failed_out = _image_issue_output(
                e, message, original_state, 'OCR_FAILED',
                '图片转录失败（OCR_FAILED），坏转录未送模型，需人工查看原图',
            )
            packed = _spot_output_pack(failed_out)
            # security_blocked=yes 仅作为「短路直出」的路由标记，业务状态为 needs_clarification
            return dict(packed, payload_json='', message_json=_compact_spot_json(message), security_blocked='yes')
    elif transcription:
        # OCR 转录同义词归一化（0fr→ofr、6id→bid …）：只作用于转录文本，聊天原文不动；前后文本与替换明细留痕
        ocr_trace = _spot_ocr_normalization_trace(transcription)
        transcription = ocr_trace['ocr_text_normalized']
        message.update(ocr_trace)
        message['source_raw_text'] = message.get('raw_text', '')
        message['raw_text'] = (str(message.get('raw_text') or '') + '\n' + transcription).strip()
        message['transcription'] = transcription
        message['ocr_status'] = 'ok'

    reply_snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
    reply_ctx = message.get('reply_context') if isinstance(message.get('reply_context'), dict) else None
    payload = {
        'message': {
            'message_id': message['message_id'],
            'conversation_id': message['conversation_id'],
            'message_direction': message.get('message_direction'),
            'sender_id': message.get('sender_id'),
            'message_time': message.get('message_time'),
            'reply_to_message_id': message.get('reply_to_message_id'),
            'target_quote_id': message.get('target_quote_id'),
            'raw_text': message['raw_text'],
        },
        'focus_inquiry_id': prompt_state.get('focus_inquiry_id'),
        'focus_quote_id': prompt_state.get('focus_quote_id'),
        'active_fuzzy_inquiries': [
            {
                'fuzzy_inquiry_id': f['fuzzy_inquiry_id'],
                'status': f.get('status'),
                'fields': f.get('fields'),
            }
            for f in prompt_state.get('fuzzy_inquiries', [])
            if f.get('status') == 'open'
        ][-5:],
        'active_inquiries': [
            {
                'inquiry_id': i['inquiry_id'],
                'status': i['status'],
                'version': i['version'],
                'fields': i['fields'],
            }
            for i in prompt_state.get('inquiries', [])
            if i.get('status') not in ('cancelled',)
        ][-10:],
        'bond_anchors': list(prompt_state.get('bond_anchors', {}).values())[-15:],
    }
    # 被引消息：引文原文（快照优先）与被引消息已识别出的行情/询价/成交，供模型判断当前短句指向哪只券、以哪一价为锚点
    if reply_snap and str(reply_snap.get('raw_text') or '').strip():
        payload['message']['reply_snapshot'] = {
            'message_id': reply_snap.get('message_id'),
            'message_direction': reply_snap.get('message_direction'),
            'raw_text': str(reply_snap.get('raw_text') or '')[:2000],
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
    )
    payload_json_str = _compact_spot_json(payload)
    if len(payload_json_str) >= 76000:
        payload['message'].pop('reply_context', None)
        payload['bond_anchors'] = payload.get('bond_anchors', [])[-8:]
        payload['active_inquiries'] = payload.get('active_inquiries', [])[-6:]
        if len(str(payload['message'].get('raw_text') or '')) > 12000:
            payload['message']['raw_text'] = str(payload['message']['raw_text'])[:12000]
        payload_json_str = _compact_spot_json(payload)
    msg_out_obj = message
    msg_out_str = _compact_spot_json(msg_out_obj)
    if len(msg_out_str) >= 76000:
        msg_out_obj = copy.deepcopy(message)
        for k_txt in ('raw_text', 'transcription', 'source_raw_text', 'ocr_text_raw', 'ocr_text_normalized'):
            if isinstance(msg_out_obj.get(k_txt), str) and len(msg_out_obj[k_txt]) > 20000:
                msg_out_obj[k_txt] = msg_out_obj[k_txt][:20000]
        if isinstance(msg_out_obj.get('ocr_replacements'), list) and len(msg_out_obj['ocr_replacements']) > 200:
            msg_out_obj['ocr_replacements'] = msg_out_obj['ocr_replacements'][:200]
        msg_out_str = _compact_spot_json(msg_out_obj)
    return {
        'payload_json': payload_json_str,
        'message_json': msg_out_str,
        'security_blocked': 'no',
        **{k: '' for k in empty_keys},
    }


def finalize_spot_context(
    model_output: str,
    message_json: str,
    state_json: str,
    master_data_json: str = '[]',
    security_base_state_json: str = '',
) -> dict:
    e = _spot_engine()
    message = json.loads(message_json)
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

    # 运行证据绑定上下文状态归约，并融合真实大模型提取且通过八道零恶化仲裁门控校验的要素
    out = e['process_spot_message'](message, base_state)
    raw_text = str(message.get('raw_text') or '')
    msg_dir = str(message.get('message_direction') or 'sent').strip().lower()
    llm_enabled = _is_spot_llm_enabled(message)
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
    valid_llm_events = []
    any_inquiry_mutated = False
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
    if patch_allowed and isinstance(parsed_model, dict) and isinstance(parsed_model.get('events'), list):
        # 券码只按“同一只券”核对：锚点（含主数据富化）里简称→券码。不能拿会话里任意一只券的券码填到当前询价上
        codes_by_name: dict[str, set] = {}
        for a in out['state'].get('bond_anchors', {}).values():
            if a.get('bond_code') and a.get('bond_name'):
                codes_by_name.setdefault(str(a['bond_name']), set()).add(str(a['bond_code']).split('.')[0])
        rule_tids = [str(x) for x in (analysis_obj.get('target_inquiry_ids') or []) if x]
        closed_statuses = frozenset({'filled', 'cancelled', 'withdrawn', 'expired'})
        forbidden_ev_intents = frozenset({'CANCEL', 'CHAT', 'DEAL', 'DEAL_REPORT'})
        field_aliases = {
            'our_yield_pct': 'yield_pct',
            'our_volume_wan': 'volume_wan',
        }
        for ev in parsed_model['events']:
            if not isinstance(ev, dict):
                continue
            valid_llm_events.append(ev)
            ev_intent = str(ev.get('intent') or '').strip().upper()
            if ev_intent in forbidden_ev_intents:
                continue
            tid = str(ev.get('target_inquiry_id') or '').strip()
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
                if str(inq.get('status') or '') in closed_statuses:
                    continue
                mutated = False
                for fk, fv in fields.items():
                    if fv is None or inq['fields'].get(fk) is not None:
                        continue
                    # 发言方单侧写槽硬门控（G2）：对手发言严禁写入我方量/我方户名/交割；我方发言严禁改写对手价量
                    if msg_dir == 'received':
                        if fk in ('volume_wan', 'our_account_raw', 'settlement_raw'):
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

                    # 原文与锚点证据门控：模型补充字段必须在当前未遮罩原文或同券已知锚点中有据可查
                    if fk in ('our_account_raw', 'settlement_raw') and isinstance(fv, str) and fv.strip() and fv.strip() in raw_text:
                        inq['fields'][fk] = fv.strip()
                        if fk == 'settlement_raw' and 'enrich_delivery_date_fields' in e:
                            e['enrich_delivery_date_fields'](inq['fields'], message.get('message_time'))
                        mutated = True
                    elif fk == 'exercise_flag' and fv in ('行权', '到期') and fv in raw_text:
                        inq['fields'][fk] = fv
                        mutated = True
                    elif (
                        fk == 'bond_code' and isinstance(fv, str)
                        and re.fullmatch(r'\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?', fv.strip(), re.I)
                        and (
                            fv.strip() in raw_text
                            or fv.strip().split('.')[0] in codes_by_name.get(str(inq['fields'].get('bond_name') or ''), set())
                        )
                    ):
                        inq['fields'][fk] = fv.strip()
                        mutated = True
                    elif fk in ('yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan'):
                        if isinstance(fv, bool) or not isinstance(fv, (int, float)):
                            continue
                        try:
                            f_num = float(fv)
                        except (ValueError, TypeError, OverflowError):
                            continue
                        if not math.isfinite(f_num):
                            continue
                        if fk in ('yield_pct', 'counter_yield_pct'):
                            if not (0.3 <= f_num <= 15.0):
                                continue
                            if _numeric_token_in_masked_text(f_num, masked_numeric_source):
                                inq['fields'][fk] = f_num
                                mutated = True
                        else:
                            if _volume_has_valid_evidence(f_num, masked_numeric_source):
                                inq['fields'][fk] = f_num
                                mutated = True
                if mutated:
                    any_inquiry_mutated = True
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

    if any_inquiry_mutated:
        if 'build_business_records' in e:
            out['business_records'] = e['build_business_records'](out['state'])
        else:
            inq_by_id = {inq['inquiry_id']: inq for inq in out['state'].get('inquiries', [])}
            for rec in out.get('business_records', []):
                if rec.get('inquiry_id') in inq_by_id:
                    rec['fields'] = copy.deepcopy(inq_by_id[rec['inquiry_id']]['fields'])

    if llm_invoked:
        out.setdefault('message_analysis', {})['llm_invoked'] = True
        out['message_analysis']['llm_event_count'] = len(valid_llm_events)
        out['message_analysis']['llm_patch_applied'] = any_inquiry_mutated
    if message.get('ocr_status') == 'failed':
        # 视觉开启但转录失败：文字照常解析，图片内容未知，需人工查看
        ocr_issue = {'message_id': str(message.get('message_id', '')), 'code': 'OCR_FAILED'}
        if ocr_issue not in out.setdefault('issues', []):
            out['issues'].append(ocr_issue)
            out['state'].setdefault('issues', []).append(ocr_issue)
        out['processing_status'] = 'needs_clarification'
    elif _is_image_message(message) and _effective_vision(message) == 'off':
        _add_notice(out, 'IMAGE_SKIPPED', message)
    out = _enrich_with_master_data(out, master_data_json)
    return _spot_output_pack(out)
