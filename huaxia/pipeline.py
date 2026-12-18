"""Single-message rule/model orchestration. No datasets or historical lookup."""
import json
import re


def _single_security_result(value,message_id):
    handler=globals().get('scan_prompt_input')
    if handler is None:
        from huaxia.prompt_injection import scan_prompt_input as handler
    security=handler(value)
    if security['verdict']!='block':return None
    return {'schema_version':'1.0','message_id':str(message_id),'processing_status':'security_blocked',
            'security':security,'intents':[],'items':[],'matches':[],
            'issues':['PROMPT_INPUT_BLOCKED'],'master_data_version':None,
            'extraction_engine':'deterministic_security_filter'}


def _rules(text):
    if '_COLLATERAL_RULE' in globals():
        collateral = _COLLATERAL_RULE
        repo = _REPO_RULE
    else:
        from huaxia.collateral_rules import parse_collateral as collateral
        from huaxia.repo_rules import parse_repo as repo
    # The user explicitly excludes mixed-scale implicit-unit sums. Detect the
    # ambiguous grammar rather than matching a particular example sentence.
    if re.search(r'借|出|回购|隔夜', text):
        for match in re.finditer(r'(?<![\d.])(\d+(?:\s*\+\s*\d+)+)\s*(?:亿|[eE])(?=$|[\s，,；;。!！~～])', text):
            values = [int(x.strip()) for x in match.group(1).split('+')]
            if max(values) >= 1000 and min(values) < 100:
                return {'processing_status': 'unsupported', 'intents': [], 'items': []}
    candidate = collateral(text)
    if candidate is not None:
        return candidate
    # Compose only fully recognized, different business clauses. Unknown text
    # is never discarded, and a structured account record is not split by field.
    clauses = [p.strip() for p in re.split(r'[。；;]+|(?<!\d)\.(?!\d)', text) if p.strip()]
    if len(clauses) > 1:
        documents = [collateral(part) or repo(part) for part in clauses]
        if all(d is not None for d in documents):
            kinds = {kind for d in documents for kind in d.get('intents', [])}
            if kinds == {'REPO_QUOTE', 'COLLATERAL_REQUEST'}:
                items = [item for d in documents for item in d['items']]
                return {'intents': list(dict.fromkeys(item['kind'] for item in items)), 'items': items}
    candidate = repo(text)
    if candidate is not None:
        return candidate
    # Without any value-bearing finance/account/action token there is no field
    # in this contract to extract. This is a feature gate, not a sentence list.
    signal = r'\d|隔夜|O/N|券|借|融入|融出|回购|资金|钱|期限|利率|金额|本金|评级|账户|户|交易员|机构|发行人|对手|本方|资管|银行|信托|证券|基金|理财|存单|信用|专户|国股|国企|上清|中债|(?:AAA|AA)[+-]?|PPN|\bCD\b|(?:出|收)(?:$|资|款|隔夜|整量)|[一二三四五六七八九十百千万亿]+(?:天|个月|月|亿|万|元)'
    if text.strip() and not re.search(signal, text, re.I):
        return {'intents': ['CHAT'], 'items': []}
    return None


def _guard_functions():
    if 'validate' in globals() and 'preprocess' in globals():
        return preprocess, validate, parse_model_json
    from huaxia.guard import preprocess as pre, validate as check, parse_model_json as parse
    return pre, check, parse


def prepare(message_id, raw_text, content_type, message_direction, images=None, images_present=None, master_data_json='[]', metadata=None):
    blocked=_single_security_result({'raw_text':raw_text,'metadata':metadata},message_id)
    if blocked:return {'fast':'yes','result_json':json.dumps(blocked,ensure_ascii=False),'image_mode':'no'}
    pre, check, _ = _guard_functions()
    if images_present is not None:
        images = ['present'] if images_present else []
    out = pre(message_id, raw_text, content_type, message_direction, images)
    if out is not None:
        out['extraction_engine'] = 'deterministic_filter'
    elif content_type == 'text':
        candidate = _rules(str(raw_text or ''))
        if candidate is not None:
            checked = check(candidate, message_id, raw_text, message_direction, content_type, master_data_json)
            if checked['processing_status'] in ('success', 'direction_unresolved', 'unsupported'):
                out = checked
                out['extraction_engine'] = 'deterministic_parser'
    return {'fast': 'yes' if out is not None else 'no',
            'result_json': json.dumps(out, ensure_ascii=False, allow_nan=False) if out is not None else '',
            'image_mode': 'yes' if content_type in ('image', 'mixed') else 'no'}


def _ocr_trace(transcription):
    """OCR 同义词归一化（0fr→ofr、6id→bid、5OOO万→5000万 …）：只作用于转录文本，不动聊天原文。

    返回 ocr_normalization_trace 三件套；归一化不可用或出错时返回 None。"""
    if not isinstance(transcription, str) or not transcription.strip():
        return None
    norm_fn = globals().get('ocr_normalization_trace')
    if norm_fn is None:
        try:
            from huaxia.ocr_normalize import ocr_normalization_trace as norm_fn
        except ImportError:
            return None
    try:
        trace = norm_fn(transcription)
    except Exception:  # noqa: BLE001
        return None
    return trace if isinstance(trace, dict) else None


def _normalized_transcription(transcription):
    trace = _ocr_trace(transcription)
    return (trace or {}).get('ocr_text_normalized') or transcription


def _attach_ocr_trace(out, trace):
    # guard.validate 会重建结果字典，OCR 留痕必须在校验之后再挂
    if trace and isinstance(out, dict):
        out['ocr_text_raw'] = trace.get('ocr_text_raw')
        out['ocr_text_normalized'] = trace.get('ocr_text_normalized')
        out['ocr_replacements'] = trace.get('ocr_replacements')
    return out


def finish(model_output='', message_id='', raw_text='', message_direction='received', content_type='text', master_data_json='[]'):
    pre, check, parse = _guard_functions()
    parsed = None
    try:
        parsed = parse(model_output)
        parsed_for_scan = parsed
    except (ValueError, TypeError, AttributeError):
        parsed_for_scan = model_output
    blocked=_single_security_result({'raw_text':raw_text,'model_output':parsed_for_scan},message_id)
    if blocked:return {'result_json':json.dumps(blocked,ensure_ascii=False),'processing_status':'security_blocked'}
    engine = 'qwen'
    out = None
    ocr_trace = None
    if content_type in ('image', 'mixed') and isinstance(parsed, dict):
        transcription = parsed.get('transcription')
        if isinstance(transcription, str) and transcription.strip():
            ocr_trace = _ocr_trace(transcription)
            if ocr_trace:
                transcription = ocr_trace.get('ocr_text_normalized') or transcription
            text = str(raw_text or '') + ('\n' if raw_text else '') + transcription
            filtered = pre(message_id, text, 'text', message_direction)
            rule = filtered if filtered is not None else _rules(text)
            if rule is not None and rule.get('intents') == ['CHAT'] and parsed.get('intents') and parsed.get('intents') != ['CHAT']:
                rule = None
            if rule is not None:
                rule = dict(rule, transcription=transcription)
                checked = check(rule, message_id, raw_text, message_direction, content_type, master_data_json)
                if checked['processing_status'] in ('success', 'direction_unresolved', 'unsupported'):
                    out, engine = checked, 'qwen_vision_and_deterministic_parser'
    if out is None:
        out = check(parsed if isinstance(parsed, dict) else model_output, message_id, raw_text, message_direction, content_type, master_data_json)
    _attach_ocr_trace(out, ocr_trace)
    out['extraction_engine'] = engine
    return {'result_json': json.dumps(out, ensure_ascii=False, allow_nan=False), 'processing_status': out['processing_status']}


def finish_image(model_output='', message_id='', raw_text='', message_direction='received', content_type='image', master_data_json='[]'):
    """OCR-only images use rules; unfamiliar text explicitly routes to a model.

    交给后备文本模型的 transcription 是 OCR 归一化后的文本（聊天原文 raw_text 不动）。"""
    _, _, parse = _guard_functions()
    out = finish(model_output, message_id, raw_text, message_direction, content_type, master_data_json)
    if out['processing_status']=='security_blocked':return dict(out,transcription='',fallback='no')
    transcription = ''
    fallback = 'no'
    try:
        doc = parse(model_output)
        if isinstance(doc.get('transcription'), str):
            transcription = _normalized_transcription(doc['transcription'])
        if transcription.strip() and out['processing_status'] == 'parse_error' and not doc.get('items') and not doc.get('intents'):
            fallback = 'yes'
    except (ValueError, TypeError, AttributeError):
        pass
    return dict(out, transcription=transcription, fallback=fallback)


def finish_image_fallback(model_output='', transcription='', message_id='', raw_text='', message_direction='received', master_data_json='[]'):
    blocked=_single_security_result({'raw_text':raw_text,'transcription':transcription,'model_output':model_output},message_id)
    if blocked:return {'result_json':json.dumps(blocked,ensure_ascii=False),'processing_status':'security_blocked'}
    _, check, parse = _guard_functions()
    try:
        doc = parse(model_output)
        doc['transcription'] = transcription
    except (ValueError, TypeError, AttributeError):
        doc = model_output
    out = check(doc, message_id, raw_text, message_direction, 'image', master_data_json)
    out['extraction_engine'] = 'qwen_vision_and_qwen_text'
    return {'result_json': json.dumps(out, ensure_ascii=False, allow_nan=False), 'processing_status': out['processing_status']}
