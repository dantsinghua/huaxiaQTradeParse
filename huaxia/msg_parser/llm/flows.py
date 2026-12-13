"""F-A ~ F-E 五个原子 Dify 流程的输入构造、JSON Schema 加载与输出严格校验。"""
from __future__ import annotations

import json
import math
import re
from enum import Enum
from pathlib import Path
from typing import Any

from ..rules.report import llm_allowed_fields_for


class FlowId(str, Enum):
    FA = 'F-A'
    FB = 'F-B'
    FC = 'F-C'
    FD = 'F-D'
    FE = 'F-E'


_SCHEMA_DIR = Path(__file__).resolve().parent / 'prompts' / 'schemas'
_FLOW_SCHEMA_FILES: dict[str, str] = {
    'F-A': 'fa_residual.schema.json',
    'fa_residual': 'fa_residual.schema.json',
    'F-B': 'fb_speech_act.schema.json',
    'fb_speech_act': 'fb_speech_act.schema.json',
    'F-C': 'fc_quote_residual.schema.json',
    'fc_quote_residual': 'fc_quote_residual.schema.json',
    'F-D': 'fd_review.schema.json',
    'fd_review': 'fd_review.schema.json',
    'F-E': 'fe_vision.schema.json',
    'fe_vision': 'fe_vision.schema.json',
}
_SCHEMA_CACHE: dict[str, dict[str, Any]] = {}

_FA_SPEECH_ACTS = {
    'QUOTE_PROPOSE', 'SUPPLEMENT_ONLY', 'PURE_CONFIRM', 'PARTIAL_CONFIRM',
    'QUESTION', 'HOLD_CHAT', 'STAND_FIRM', 'CANCEL_INTENT', 'OTHER',
}
_FB_LABELS = {
    'PURE_CONFIRM', 'PARTIAL_CONFIRM', 'QUOTE_PROPOSE', 'QUESTION',
    'HOLD_CHAT', 'STAND_FIRM', 'CANCEL_INTENT', 'OTHER',
}
_FA_NUM_FIELDS = {'our_yield_pct', 'our_volume_wan', 'counter_yield_pct', 'counter_volume_wan'}
_FA_STR_FIELDS = {'our_direction', 'our_account_raw', 'settlement_raw', 'exercise_flag', 'bond_code'}
_FA_ALL_FIELDS = _FA_NUM_FIELDS | _FA_STR_FIELDS
_FC_KINDS = {'QUOTE', 'VALUATION_ONLY', 'NOT_QUOTE'}
_FD_CODES = {
    'DIRECTION_SUSPECT', 'SIDE_SWAP_SUSPECT', 'VALUE_SUSPECT',
    'UNEXPECTED_INQUIRY', 'MISSED_UPDATE', 'BOND_MISMATCH', 'OTHER',
}
_FD_FIELDS = {
    'our_direction', 'our_yield_pct', 'our_volume_wan',
    'counter_yield_pct', 'counter_volume_wan', 'bond_name', 'action',
}


def load_schema(flow_or_name: str | FlowId) -> dict[str, Any]:
    key = getattr(flow_or_name, 'value', str(flow_or_name))
    fname = _FLOW_SCHEMA_FILES.get(key)
    if not fname:
        raise KeyError(f'Unknown flow schema: {flow_or_name}')
    if fname not in _SCHEMA_CACHE:
        _SCHEMA_CACHE[fname] = json.loads((_SCHEMA_DIR / fname).read_text(encoding='utf-8'))
    return _SCHEMA_CACHE[fname]


def _is_num(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def _is_prob(x: Any) -> bool:
    return _is_num(x) and 0.0 <= float(x) <= 1.0


def validate_schema(flow: str | FlowId, obj: Any, *, section: str = 'output') -> list[str]:
    """零外部依赖校验 F-A ~ F-E 的输出结构，拒绝旧协议字段及缺 evidence/confidence 的伪造对象。"""
    fid = getattr(flow, 'value', str(flow))
    errs: list[str] = []
    if not isinstance(obj, dict):
        return ['root must be a JSON object']
    if section != 'output':
        return []

    if fid == 'F-A':
        extra_top = set(obj.keys()) - {'segment_id', 'events', 'unparsed'}
        if extra_top:
            errs.append(f'unexpected top-level keys: {sorted(extra_top)}')
        if not isinstance(obj.get('segment_id'), str) or not obj.get('segment_id'):
            errs.append('segment_id must be a non-empty string')
        events = obj.get('events')
        if not isinstance(events, list):
            errs.append('events must be a list')
            return errs
        if len(events) > 3:
            errs.append('events maxItems=3 exceeded')
        for idx, ev in enumerate(events):
            if not isinstance(ev, dict):
                errs.append(f'events[{idx}] must be an object')
                continue
            req_ev = {'target_ref', 'speech_act', 'fields', 'confidence'}
            if set(ev.keys()) != req_ev:
                errs.append(f'events[{idx}] keys mismatch: got {sorted(ev.keys())}')
                continue
            if ev['target_ref'] is not None and not isinstance(ev['target_ref'], str):
                errs.append(f'events[{idx}].target_ref must be str or null')
            if ev['speech_act'] not in _FA_SPEECH_ACTS:
                errs.append(f'events[{idx}].speech_act invalid: {ev["speech_act"]!r}')
            if not _is_prob(ev['confidence']):
                errs.append(f'events[{idx}].confidence invalid')
            fields = ev['fields']
            if not isinstance(fields, dict):
                errs.append(f'events[{idx}].fields must be an object')
                continue
            for fk, fv in fields.items():
                if fk not in _FA_ALL_FIELDS:
                    errs.append(f'events[{idx}].fields.{fk} not in F-A schema')
                    continue
                if not isinstance(fv, dict) or set(fv.keys()) != {'value', 'evidence', 'confidence'}:
                    errs.append(f'events[{idx}].fields.{fk} must have {{value, evidence, confidence}}')
                    continue
                if not isinstance(fv.get('evidence'), str) or not fv['evidence'].strip():
                    errs.append(f'events[{idx}].fields.{fk}.evidence must be non-empty string')
                if not _is_prob(fv.get('confidence')):
                    errs.append(f'events[{idx}].fields.{fk}.confidence invalid')
                if fk in _FA_NUM_FIELDS and not _is_num(fv.get('value')):
                    errs.append(f'events[{idx}].fields.{fk}.value must be number')
                elif fk in _FA_STR_FIELDS and (not isinstance(fv.get('value'), str) or not fv['value'].strip()):
                    errs.append(f'events[{idx}].fields.{fk}.value must be non-empty string')
        if 'unparsed' in obj and not isinstance(obj['unparsed'], list):
            errs.append('unparsed must be a list')
        return errs

    if fid == 'F-B':
        req = {'segment_id', 'label', 'evidence', 'negated', 'question', 'conditional', 'carries_params', 'confidence'}
        if set(obj.keys()) != req:
            return [f'F-B keys mismatch: got {sorted(obj.keys())} expected {sorted(req)}']
        if not isinstance(obj['segment_id'], str) or not obj['segment_id']:
            errs.append('segment_id invalid')
        if obj['label'] not in _FB_LABELS:
            errs.append(f'label invalid: {obj["label"]!r}')
        if not isinstance(obj['evidence'], str):
            errs.append('evidence must be string')
        for bk in ('negated', 'question', 'conditional', 'carries_params'):
            if not isinstance(obj[bk], bool):
                errs.append(f'{bk} must be boolean')
        if not _is_prob(obj['confidence']):
            errs.append('confidence invalid')
        return errs

    if fid == 'F-C':
        if set(obj.keys()) != {'quotes'} or not isinstance(obj.get('quotes'), list):
            return ['F-C must contain only quotes: list']
        req_q = {'line_no', 'kind', 'bond_code', 'bond_name', 'bid_yield_pct', 'bid_volume_wan', 'ofr_yield_pct', 'ofr_volume_wan', 'confidence'}
        opt_q = {'exercise_flag'}
        for idx, q in enumerate(obj['quotes']):
            if not isinstance(q, dict):
                errs.append(f'quotes[{idx}] must be object')
                continue
            keys = set(q.keys())
            if not (req_q <= keys <= (req_q | opt_q)):
                errs.append(f'quotes[{idx}] keys invalid: {sorted(keys)}')
                continue
            if not isinstance(q['line_no'], int) or isinstance(q['line_no'], bool):
                errs.append(f'quotes[{idx}].line_no must be integer')
            if q['kind'] not in _FC_KINDS:
                errs.append(f'quotes[{idx}].kind invalid')
            if not _is_prob(q['confidence']):
                errs.append(f'quotes[{idx}].confidence invalid')
            for nk in ('bid_yield_pct', 'bid_volume_wan', 'ofr_yield_pct', 'ofr_volume_wan'):
                cell = q.get(nk)
                if cell is None:
                    continue
                if not isinstance(cell, dict) or set(cell.keys()) != {'value', 'evidence'}:
                    errs.append(f'quotes[{idx}].{nk} invalid wrapper')
                    continue
                if cell['value'] is not None and (not _is_num(cell['value']) or not isinstance(cell['evidence'], str) or not cell['evidence'].strip()):
                    errs.append(f'quotes[{idx}].{nk} value/evidence invalid')
            for sk in ('bond_code', 'bond_name', 'exercise_flag'):
                if sk not in q or q[sk] is None:
                    continue
                cell = q[sk]
                if not isinstance(cell, dict) or set(cell.keys()) != {'value', 'evidence'}:
                    errs.append(f'quotes[{idx}].{sk} invalid wrapper')
                    continue
                if cell['value'] is not None and (not isinstance(cell['value'], str) or not isinstance(cell['evidence'], str) or not cell['evidence'].strip()):
                    errs.append(f'quotes[{idx}].{sk} value/evidence invalid')
        return errs

    if fid == 'F-D':
        if set(obj.keys()) != {'verdict', 'flags'}:
            return [f'F-D keys invalid: {sorted(obj.keys())}']
        if obj['verdict'] not in ('OK', 'SUSPECT'):
            errs.append('verdict must be OK or SUSPECT')
        if not isinstance(obj['flags'], list):
            errs.append('flags must be list')
            return errs
        req_f = {'code', 'field', 'evidence', 'reason', 'confidence'}
        opt_f = {'rule_value', 'suspected_value'}
        for idx, fl in enumerate(obj['flags']):
            if not isinstance(fl, dict):
                errs.append(f'flags[{idx}] must be object')
                continue
            if not (req_f <= set(fl.keys()) <= (req_f | opt_f)):
                errs.append(f'flags[{idx}] keys invalid')
                continue
            if fl['code'] not in _FD_CODES:
                errs.append(f'flags[{idx}].code invalid')
            if fl['field'] not in _FD_FIELDS:
                errs.append(f'flags[{idx}].field invalid')
            if not isinstance(fl['evidence'], str) or not isinstance(fl['reason'], str):
                errs.append(f'flags[{idx}] evidence/reason must be str')
            if not _is_prob(fl['confidence']):
                errs.append(f'flags[{idx}].confidence invalid')
        return errs

    if fid == 'F-E':
        if set(obj.keys()) != {'transcription', 'line_count', 'contains_table', 'uncertain'}:
            return [f'F-E keys invalid: {sorted(obj.keys())}']
        if not isinstance(obj['transcription'], str):
            errs.append('transcription must be str')
        if not isinstance(obj['line_count'], int) or isinstance(obj['line_count'], bool) or obj['line_count'] < 0:
            errs.append('line_count invalid')
        if not isinstance(obj['contains_table'], bool):
            errs.append('contains_table must be bool')
        if not isinstance(obj['uncertain'], (list, bool)):
            errs.append('uncertain must be list or bool')
        return errs

    return [f'unsupported flow {fid}']


def _unwrap_json_fence(raw_text: str) -> str:
    s = raw_text.strip()
    m = re.match(r'^```(?:json)?\s*(.*?)\s*```$', s, re.S | re.I)
    return m.group(1).strip() if m else s


def parse_output(flow: str | FlowId, raw_text: Any) -> tuple[dict[str, Any] | None, str | None]:
    """解析并严格按 Schema 校验模型输出，失败返回 (None, error_reason)。"""
    if raw_text is None:
        return None, 'EMPTY_OUTPUT'
    if isinstance(raw_text, dict):
        obj = raw_text
    elif isinstance(raw_text, str):
        cleaned = _unwrap_json_fence(raw_text)
        if not cleaned:
            return None, 'EMPTY_OUTPUT'
        try:
            obj = json.loads(cleaned)
        except ValueError as exc:
            return None, f'INVALID_JSON:{exc}'
    else:
        return None, f'UNEXPECTED_TYPE:{type(raw_text).__name__}'

    errs = validate_schema(flow, obj, section='output')
    if errs:
        coerced = _coerce_numeric_strings(flow, obj)
        if coerced:
            errs = validate_schema(flow, obj, section='output')
    if errs:
        return None, '; '.join(errs[:3])
    return obj, None


_STRICT_NUM_STR_RE = re.compile(r'^\s*[+-]?(?:\d+(?:\.\d+)?|\.\d+)\s*$')


def _strict_num(v: Any) -> tuple[bool, Any]:
    """仅把合法的纯数字字符串（如 "2.38"、"9000"）转成 number；带单位/百分号/千分位/空串等一律不转。"""
    if isinstance(v, str) and _STRICT_NUM_STR_RE.fullmatch(v):
        s = v.strip()
        try:
            num = float(s)
        except ValueError:
            return False, v
        if not math.isfinite(num):
            return False, v
        return True, (int(num) if re.fullmatch(r'[+-]?\d+', s) else num)
    return False, v


def _coerce_numeric_strings(flow: str | FlowId, obj: Any) -> int:
    """对 Schema 中的数值字段（值与置信度）做严格的纯数字字符串转换，返回转换个数。
    evidence 原样保留，转换后仍走 G3 证据逐字校验。"""
    fid = getattr(flow, 'value', str(flow))
    n = 0
    if not isinstance(obj, dict):
        return 0

    def _fix(container: dict, key: str) -> None:
        nonlocal n
        if key in container:
            ok, val = _strict_num(container[key])
            if ok:
                container[key] = val
                n += 1

    if fid in ('F-A', 'fa_residual'):
        for ev in obj.get('events') or []:
            if not isinstance(ev, dict):
                continue
            _fix(ev, 'confidence')
            for fk, fv in (ev.get('fields') or {}).items() if isinstance(ev.get('fields'), dict) else []:
                if isinstance(fv, dict):
                    _fix(fv, 'confidence')
                    if fk in _FA_NUM_FIELDS:
                        _fix(fv, 'value')
    elif fid in ('F-B', 'fb_speech_act'):
        _fix(obj, 'confidence')
    elif fid in ('F-C', 'fc_quote_residual'):
        for q in obj.get('quotes') or []:
            if not isinstance(q, dict):
                continue
            _fix(q, 'confidence')
            if isinstance(q.get('line_no'), str) and re.fullmatch(r'\s*\d+\s*', q['line_no']):
                q['line_no'] = int(q['line_no'])
                n += 1
            for nk in ('bid_yield_pct', 'bid_volume_wan', 'ofr_yield_pct', 'ofr_volume_wan'):
                if isinstance(q.get(nk), dict):
                    _fix(q[nk], 'value')
    return n


def _recent_turns(history: list[dict[str, Any]] | None) -> list[dict[str, str]]:
    out: list[dict[str, str]] = []
    for h in (history or [])[-3:]:
        if not isinstance(h, dict):
            continue
        spk = 'our' if str(h.get('message_direction') or '').lower() == 'sent' else 'counter'
        out.append({'speaker': spk, 'text': str(h.get('raw_text') or '')[:300]})
    return out


def build_fa_call(seg: Any, report: Any, message: dict[str, Any], history: list[dict[str, Any]] | None = None):
    """构造 F-A 残余口语抽取 FlowCall。"""
    from .executor import FlowCall

    direction = getattr(report, 'direction', None) or message.get('message_direction') or 'received'
    speaker = 'our' if str(direction).lower() == 'sent' else 'counter'
    cands_payload: list[dict[str, Any]] = []
    allowed_targets: list[str] = []
    for idx, c in enumerate(list(getattr(seg, 'candidates', None) or [])[:5], 1):
        ref = str(getattr(c, 'target_ref', None) or f'c{idx}')
        slots = getattr(c, 'slots', None) or {}
        cands_payload.append({
            'ref': ref,
            'bond_name': getattr(c, 'bond_name', None),
            'our_direction': getattr(c, 'our_direction', None),
            'anchor_yield_pct': getattr(c, 'anchor_yield_pct', None),
            'last_proposer': getattr(c, 'last_proposer', None),
            'slots': {
                'our_yield_pct': slots.get('yield_pct'),
                'our_volume_wan': slots.get('volume_wan'),
                'counter_yield_pct': slots.get('counter_yield_pct'),
                'counter_volume_wan': slots.get('counter_volume_wan'),
            },
        })
        allowed_targets.append(ref)
    if not allowed_targets:
        allowed_targets = ['NEW']

    payload = {
        'segment_id': str(getattr(seg, 'segment_id', 's1')),
        'speaker': speaker,
        'residual_masked': str(getattr(seg, 'residual_masked', None) or getattr(seg, 'text', '') or '')[:2000],
        'masked_tokens': list(getattr(seg, 'masked_tokens', None) or []),
        'allowed_fields': llm_allowed_fields_for(direction),
        'candidates': cands_payload,
        'allowed_targets': allowed_targets,
        'recent': _recent_turns(history),
    }
    return FlowCall(
        flow='F-A',
        segment_id=payload['segment_id'],
        inputs={'payload': json.dumps(payload, ensure_ascii=False)},
    )


def build_fb_call(seg: Any, report: Any, message: dict[str, Any], history: list[dict[str, Any]] | None = None):
    """构造 F-B 言语行为判定 FlowCall。"""
    from .executor import FlowCall

    direction = getattr(report, 'direction', None) or message.get('message_direction') or 'received'
    speaker = 'our' if str(direction).lower() == 'sent' else 'counter'
    cands = list(getattr(seg, 'candidates', None) or [])
    top = cands[0] if cands else None
    last_prop = getattr(seg, 'last_proposer', None) or (getattr(top, 'last_proposer', None) if top else None)
    pending_prop = None
    if top is not None and last_prop in ('our', 'counter'):
        slots = getattr(top, 'slots', None) or {}
        pending_prop = {
            'by': last_prop,
            'bond_name': getattr(top, 'bond_name', None),
            'yield_pct': slots.get('yield_pct') if last_prop == 'our' else slots.get('counter_yield_pct'),
            'volume_wan': slots.get('volume_wan') if last_prop == 'our' else slots.get('counter_volume_wan'),
        }
    payload = {
        'segment_id': str(getattr(seg, 'segment_id', 's1')),
        'speaker': speaker,
        'text': str(getattr(seg, 'text', '') or '')[:500],
        'last_proposer': last_prop if last_prop in ('our', 'counter') else None,
        'pending_proposal': pending_prop,
        'recent': _recent_turns(history),
    }
    return FlowCall(
        flow='F-B',
        segment_id=payload['segment_id'],
        inputs={'payload': json.dumps(payload, ensure_ascii=False)},
    )


def build_fc_call(report: Any, message: dict[str, Any]):
    """构造 F-C 行情残余行抽取 FlowCall。"""
    from .executor import FlowCall

    direction = getattr(report, 'direction', None) or message.get('message_direction') or 'received'
    speaker = 'our' if str(direction).lower() == 'sent' else 'counter'
    lines = [
        {'line_no': int(item.get('line_no', i + 1)), 'text': str(item.get('text') or '')[:1500]}
        for i, item in enumerate(list(getattr(report, 'quote_residual_lines', None) or [])[:20])
    ]
    payload = {
        'speaker': speaker,
        'header_hint': None,
        'lines': lines,
    }
    return FlowCall(
        flow='F-C',
        segment_id='quote_residual',
        inputs={'payload': json.dumps(payload, ensure_ascii=False)},
    )


def build_fd_call(
    message: dict[str, Any],
    state_before: dict[str, Any],
    result_after: dict[str, Any],
    history: list[dict[str, Any]] | None = None,
):
    """构造 F-D 只读异步复核 FlowCall。"""
    from .executor import FlowCall

    direction = message.get('message_direction') or 'received'
    speaker = 'our' if str(direction).lower() == 'sent' else 'counter'
    st_after = result_after.get('state') or {}
    inqs_before = {str(i.get('inquiry_id')): i for i in (state_before.get('inquiries') or []) if isinstance(i, dict)}
    inqs_after = {str(i.get('inquiry_id')): i for i in (st_after.get('inquiries') or []) if isinstance(i, dict)}
    tids = list((result_after.get('message_analysis') or {}).get('target_inquiry_ids') or [])
    focus_id = tids[0] if tids else st_after.get('focus_inquiry_id')

    def _slot_snap(inq: dict[str, Any] | None) -> dict[str, Any] | None:
        if not inq:
            return None
        f = inq.get('fields') or {}
        return {
            'bond_name': f.get('bond_name'),
            'our_direction': f.get('our_direction'),
            'our_yield_pct': f.get('yield_pct'),
            'our_volume_wan': f.get('volume_wan'),
            'counter_yield_pct': f.get('counter_yield_pct'),
            'counter_volume_wan': f.get('counter_volume_wan'),
        }

    if focus_id and focus_id in inqs_after:
        action = 'NEW_INQUIRY' if focus_id not in inqs_before else 'UPDATE'
        before_s = _slot_snap(inqs_before.get(focus_id))
        after_s = _slot_snap(inqs_after.get(focus_id))
    elif result_after.get('quote_results'):
        action = 'MARKET_QUOTE_ONLY'
        before_s, after_s = None, None
    else:
        action = 'NONE'
        before_s, after_s = None, None

    payload = {
        'speaker': speaker,
        'raw_text': str(message.get('raw_text') or '')[:4000],
        'recent': _recent_turns(history),
        'rule_result': {
            'action': action,
            'before': before_s,
            'after': after_s,
        },
    }
    return FlowCall(
        flow='F-D',
        segment_id='review',
        inputs={'payload': json.dumps(payload, ensure_ascii=False)},
    )
