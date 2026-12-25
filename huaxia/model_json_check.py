"""Dify 代码节点。只检查事件 JSON 是否满足该节点的声明，不修正或推断业务字段。"""
import json
import math


def _object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError('DUPLICATE_PROPERTY')
    return obj


def _json_type(value):
    if value is None:
        return 'null'
    if isinstance(value, bool):
        return 'boolean'
    if isinstance(value, int) or (isinstance(value, float) and math.isfinite(value)):
        return 'number'
    if isinstance(value, str):
        return 'string'
    if isinstance(value, dict):
        return 'object'
    if isinstance(value, list):
        return 'array'
    return 'invalid'


_OPTIONAL_NULLABLE_KEYS = frozenset(('entity_type_hints', 'collateral_items', 'fields'))


def _validate(value, rule):
    expected = rule['type']
    if _json_type(value) not in (expected if isinstance(expected, list) else [expected]):
        raise ValueError('WRONG_TYPE')
    if 'enum' in rule and value not in rule['enum']:
        raise ValueError('INVALID_ENUM')
    if isinstance(value, dict):
        props = rule['properties']
        required = set(rule.get('required', ()))
        if required - value.keys():
            raise ValueError('MISSING_REQUIRED')
        if rule['additionalProperties'] is False and value.keys() - props.keys():
            raise ValueError('UNKNOWN_FIELD')
        for key, item in list(value.items()):
            if key in props:
                prop_rule = props[key]
                prop_expected = prop_rule['type']
                prop_types = prop_expected if isinstance(prop_expected, list) else [prop_expected]
                if item is None and key not in required and key in _OPTIONAL_NULLABLE_KEYS:
                    value.pop(key)
                    continue
                _validate(item, prop_rule)
    elif isinstance(value, list):
        for item in value:
            _validate(item, rule['items'])


def _strip_reasoning(text):
    """剥离模型输出前导的 <think>...</think> 和 <details>...</details> 思考块；未闭合则拒收。"""
    if not isinstance(text, str):
        raise ValueError('INVALID_JSON')
    s = text.lstrip()
    while s:
        low = s.lower()
        if low.startswith('<think') and (len(low) == 6 or low[6] in ('>', ' ', '\t', '\n', '\r')):
            open_end = s.find('>')
            close = low.find('</think>', open_end + 1 if open_end >= 0 else 6)
            if open_end < 0 or close < 0:
                raise ValueError('INVALID_JSON')
            s = s[close + 8:].lstrip()
            continue
        if low.startswith('<details') and (len(low) == 8 or low[8] in ('>', ' ', '\t', '\n', '\r')):
            open_end = s.find('>')
            close = low.find('</details>', open_end + 1 if open_end >= 0 else 8)
            if open_end < 0 or close < 0:
                raise ValueError('INVALID_JSON')
            s = s[close + 10:].lstrip()
            continue
        break
    return s


def _one_document(text):
    """允许裸 JSON 或完整围栏。整份重复可折叠，数组内的重复事件原样保留。"""
    text = _strip_reasoning(text)
    decoder = json.JSONDecoder(object_pairs_hook=_object)
    fence = chr(96) * 3
    index, end = 0, len(text)
    first, signature, original = None, None, None
    while index < end:
        if text[index].isspace():
            index += 1
            continue
        enclosed = text.startswith(fence, index)
        if enclosed:
            index += len(fence)
            if text[index:index + 4].lower() == 'json':
                index += 4
            while index < end and text[index].isspace():
                index += 1
        if enclosed and isinstance(first, dict) and text.rstrip().endswith(fence):
            # 部分模型在完整对象后又用围栏复写一次，副本只少最后的对象闭括号。
            # 只接受首份已完整解析、第二份逐字符相同且无其他内容的情形。不修补单独的残缺回答。
            duplicate = text[index:].rstrip()[:-len(fence)].rstrip()
            if duplicate == original[:-1].rstrip():
                break
        start = index
        doc, index = decoder.raw_decode(text, index)
        if signature is None:
            original = text[start:index]
        if enclosed:
            while index < end and text[index].isspace():
                index += 1
            if not text.startswith(fence, index):
                raise ValueError('INVALID_JSON')
            index += len(fence)
        else:
            # 容错模型偶发在合法裸 JSON 末尾残余的 1~2 个单反引号（如 ...}]}`），避免无谓 retry。
            rem = text[index:].strip()
            if rem and len(rem) <= 2 and set(rem) == {chr(96)}:
                index = end
        key = json.dumps(doc, sort_keys=True, ensure_ascii=False, allow_nan=False)
        if signature is None:
            first, signature = doc, key
        elif key != signature:
            raise ValueError('CONFLICTING_DOCUMENTS')
    if signature is None:
        raise ValueError('INVALID_JSON')
    return first


def _event_hints(body, schema):
    """现券的实体类型提示属于整条消息，兼容模型把它放在某个事件下或输出 null。"""
    props = schema.get('properties', {}) if isinstance(schema, dict) else {}
    if 'entity_type_hints' not in props or not isinstance(body, dict):
        return
    if 'entity_type_hints' in body and body['entity_type_hints'] is None:
        if 'entity_type_hints' not in set(schema.get('required', ())):
            body.pop('entity_type_hints')
    if not isinstance(body.get('events'), list):
        return
    for event in body['events']:
        if not isinstance(event, dict) or 'entity_type_hints' not in event:
            continue
        values = event.pop('entity_type_hints')
        if values is None:
            continue
        hints = body.setdefault('entity_type_hints', [])
        if not isinstance(values, list) or not isinstance(hints, list):
            raise ValueError('WRONG_TYPE')
        hints.extend(values)


def check_json(text, schema):
    try:
        body = _one_document(text)
        _event_hints(body, schema)
        _validate(body, schema)
        checked = json.dumps(body, ensure_ascii=False, allow_nan=False, separators=(',', ':'))
        checked.encode('utf-8')
    except (ValueError, TypeError, RecursionError) as exc:
        known = ('WRONG_TYPE', 'MISSING_REQUIRED', 'UNKNOWN_FIELD', 'INVALID_ENUM', 'DUPLICATE_PROPERTY', 'CONFLICTING_DOCUMENTS')
        reason = str(exc) if str(exc) in known else 'INVALID_JSON'
        return {'ok': 'no', 'reason': reason, 'checked': ''}
    return {'ok': 'yes', 'reason': '', 'checked': checked}

