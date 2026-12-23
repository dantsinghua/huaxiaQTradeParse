"""八道确定性合并门禁（G1–G8）与零恶化仲裁器（MergeArbiter）。

设计铁律：
1. 规则已写入字段永远只读（G1），模型冲突只产出 `LLM_DISAGREE` / `RISK_RULE_LLM_CONFLICT` 风险标记；
2. 发言方单侧写槽隔离（G2），对手消息绝不能写我方槽位，我方消息绝不能写对手槽位；
3. 强制逐字证据溯源与中文数词还原（G3）、值域/不倒挂（G4）、券码与候选集校验（G5）、生命周期与方向字面锁（G6）、禁止越权建成交/撤单（G7）、置信度与双流一致性（G8）。
"""
from __future__ import annotations

import copy
import dataclasses
import math
import re
from typing import Any, Callable

from huaxia.spot_bond_context import (
    _bond_key,
    _is_partial_element_ack,
    _enrich_inquiry_bid_ofr_highlight,
    _ingest_market_quote,
)
from huaxia.spot_bond_parser import (
    enrich_delivery_date_fields,
    infer_market,
    parse_single_volume,
    split_code_market,
)
from huaxia.spot_bond_workflow import _spot_output_pack
from huaxia.workflow_wire import loads_workflow_object

from .policy import LlmPolicy
from .review import ReviewFlag
from .rules.engine import RuleEngine, RuleHints, RuleOutcome
from .rules.report import (
    ALLOWED_FIELDS_RECEIVED,
    ALLOWED_FIELDS_SENT,
    LLM_FIELD_ALIASES,
    ParseReport,
    SegmentReport,
    SegmentStatus,
    allowed_fields_for,
)

REJECT_CODES: frozenset[str] = frozenset({
    'G1_RULE_FIELD_READONLY',
    'G1_SEGMENT_NOT_OPEN',
    'G1_QUOTE_LINE_SEGMENT',
    'G1_DUPLICATE_QUOTE',
    'G1_PARTIAL_ELEMENT_ACK',
    'G2_WRONG_SIDE',
    'G3_NO_EVIDENCE',
    'G3_PLACEHOLDER',
    'G3_EVIDENCE_IN_MASKED',
    'G3_TENOR_AS_YIELD',
    'G3_EVIDENCE_VALUE_MISMATCH',
    'G4_OUT_OF_RANGE',
    'G4_BARE_SMALL_INT',
    'G4_NOT_VERBATIM',
    'G5_BAD_BOND_CODE',
    'G5_TARGET_NOT_CANDIDATE',
    'G5_CODE_NAME_MISMATCH',
    'G6_TARGET_CLOSED',
    'G6_DIRECTION_LOCKED',
    'G6_DIRECTION_VERB_ONLY',
    'G6_IMPLIES_TRANSITION',
    'G7_ACTION_FORBIDDEN',
    'G7_SEGMENT_HARD_GATED',
    'G8_LOW_CONFIDENCE',
    'G8_FLOW_DISAGREE',
    'G8_LABEL_INCONSISTENT',
    'G8_VALUE_CONFLICT',
})

_CLOSED_STATUSES = {'cancelled', 'filled', 'expired', 'withdrawn', 'superseded'}
_PLACEHOLDER_RE = re.compile(r'\{(?:BOND|YIELD|QTY|DIR|DATE|ACCT|INST|NUM)\d*\}')
_BOND_CODE_RE = re.compile(r'^\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?$', re.I)
_ALLOWED_ACTIONS = {'FILL_SLOT', 'NEW_INQUIRY', 'SET_SPEECH_ACT', 'ADD_QUOTE_LINE'}

_CN_DIGIT = {
    '零': 0, '〇': 0, '一': 1, '壹': 1, '二': 2, '贰': 2, '两': 2,
    '三': 3, '叁': 3, '四': 4, '肆': 4, '五': 5, '伍': 5,
    '六': 6, '陆': 6, '七': 7, '柒': 7, '八': 8, '捌': 8, '九': 9, '玖': 9,
}


def _num_eq(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, (int, float)) and isinstance(b, (int, float)) and not isinstance(a, bool) and not isinstance(b, bool):
        return abs(float(a) - float(b)) < 1e-6
    return str(a).strip() == str(b).strip()


def _parse_cn_int(s: str) -> float | None:
    """解析中文数词（如 '三千'->3000, '一千五'->1500, '五百'->500, '二十'->20, '半'->0.5）。"""
    t = s.strip()
    if not t:
        return None
    if t == '半':
        return 0.5
    m_colloq_k = re.fullmatch(r'([一二两三四五六七八九])千([一二三四五六七八九])', t)
    if m_colloq_k:
        return float(_CN_DIGIT[m_colloq_k.group(1)] * 1000 + _CN_DIGIT[m_colloq_k.group(2)] * 100)
    m_colloq_w = re.fullmatch(r'([一二两三四五六七八九])百([一二三四五六七八九])', t)
    if m_colloq_w:
        return float(_CN_DIGIT[m_colloq_w.group(1)] * 100 + _CN_DIGIT[m_colloq_w.group(2)] * 10)

    units = {'十': 10, '拾': 10, '百': 100, '佰': 100, '千': 1000, '仟': 1000}
    total = 0
    cur = 0
    matched_any = False
    for ch in t:
        if ch in _CN_DIGIT:
            cur = _CN_DIGIT[ch]
            matched_any = True
        elif ch in units:
            u = units[ch]
            if cur == 0:
                cur = 1
            total += cur * u
            cur = 0
            matched_any = True
        else:
            return None
    if not matched_any:
        return None
    return float(total + cur)


def parse_evidence_volume_wan(evidence: str) -> float | None:
    """从证据文本解析现券数量（万元），兼容标准简写（2k/1.5e/3000）与中文口语数词（三千/三千万/一亿/五千万）。"""
    ev = str(evidence or '').strip()
    if not ev:
        return None
    std = parse_single_volume(ev)
    if std is not None:
        return float(std)
    # 中文口语数词提取：如 "三千" (=3000万)、"三千万" (=3000万)、"五百万" (=500万)、"一亿" (=10000万)、"一亿五" (=15000万)
    m_yi_half = re.search(r'([一二两三四五六七八九十百]+|半)\s*亿\s*([一二三四五六七八九]|半)?', ev)
    if m_yi_half:
        base = _parse_cn_int(m_yi_half.group(1))
        if base is not None:
            extra = 0.5 if m_yi_half.group(2) == '半' else (_CN_DIGIT.get(m_yi_half.group(2) or '', 0) * 0.1)
            return (base + extra) * 10000.0
    m_cn = re.search(r'([一二两三四五六七八九十百千万〇零]+)', ev)
    if m_cn:
        tok = m_cn.group(1)
        has_wan_suffix = tok.endswith('万')
        core = tok[:-1] if has_wan_suffix else tok
        if core.endswith('千') and has_wan_suffix:
            # "三千万" -> core="三千"(3000) -> 3000 万元（注意 3000万 = 3000 万元！）
            val = _parse_cn_int(core)
            return val
        if core.endswith('百') and has_wan_suffix:
            val = _parse_cn_int(core)
            return val
        val = _parse_cn_int(core)
        if val is not None:
            # 债券口语中 "量的话三千吧" / "五千" 与 "3k" / "5k" 同义，单位即万元（3000 万 / 5000 万）
            return val
    if re.fullmatch(r'\d+(?:\.\d+)?', ev):
        val = float(ev)
        return val if val >= 0.0 else None
    return None


@dataclasses.dataclass
class CandidatePatch:
    patch_id: str
    flow: str
    category: str
    segment_id: str
    action: str
    target_kind: str = 'inquiry'
    target_ref: str | None = None
    field: str | None = None
    llm_field: str | None = None
    value: Any = None
    evidence: str | None = None
    confidence: float | None = None
    speech_act: str | None = None
    run_id: str | None = None
    meta: dict[str, Any] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass
class GateVerdict:
    ok: bool
    code: str | None = None
    detail: str = ''


@dataclasses.dataclass
class Decision:
    patch_id: str
    flow: str
    segment_id: str
    target_ref: str | None
    field: str | None
    action: str
    rule_value: Any
    llm_value: Any
    final_value: Any
    source: str
    accepted: bool
    applied: bool
    policy_mode: str
    gates_passed: list[str] = dataclasses.field(default_factory=list)
    reject_gate: str | None = None
    reject_code: str | None = None
    reject_detail: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            'patch_id': self.patch_id,
            'flow': self.flow,
            'segment_id': self.segment_id,
            'target_ref': self.target_ref,
            'field': self.field,
            'action': self.action,
            'rule_value': self.rule_value,
            'llm_value': self.llm_value,
            'final_value': self.final_value,
            'source': self.source,
            'accepted': bool(self.accepted),
            'applied': bool(self.applied),
            'policy_mode': self.policy_mode,
            'gates_passed': list(self.gates_passed),
            'reject_gate': self.reject_gate,
            'reject_code': self.reject_code,
            'reject_detail': self.reject_detail,
        }


@dataclasses.dataclass
class MergeContext:
    outcome: RuleOutcome
    report: ParseReport
    state: dict[str, Any]
    segments_by_id: dict[str, SegmentReport]
    inquiries_by_id: dict[str, dict[str, Any]]
    candidate_alias_by_seg: dict[str, dict[str, str]]
    quote_lines_by_no: dict[int, str]
    fb_by_seg: dict[str, dict[str, Any]]
    min_confidence: float = 0.8

    @classmethod
    def build(
        cls,
        outcome: RuleOutcome,
        report: ParseReport,
        flow_results: list[Any] | None = None,
        *,
        min_confidence: float = 0.8,
    ) -> 'MergeContext':
        state = outcome.state_after or (outcome.result or {}).get('state') or {}
        segs_by_id: dict[str, SegmentReport] = {}
        alias_by_seg: dict[str, dict[str, str]] = {}
        for seg in report.segments:
            segs_by_id[seg.segment_id] = seg
            amap: dict[str, str] = {}
            for idx, c in enumerate(seg.candidates or [], 1):
                tref = str(c.target_ref)
                amap[tref] = tref
                amap[f'c{idx}'] = tref
            alias_by_seg[seg.segment_id] = amap

        inqs_by_id = {
            str(i.get('inquiry_id')): i
            for i in (state.get('inquiries') or [])
            if isinstance(i, dict) and i.get('inquiry_id')
        }
        qlines = {
            int(item.get('line_no', idx + 1)): str(item.get('text') or '')
            for idx, item in enumerate(report.quote_residual_lines or [])
            if isinstance(item, dict)
        }
        fb_map: dict[str, dict[str, Any]] = {}
        for r in flow_results or []:
            flow_str = str(getattr(getattr(r, 'flow', None), 'value', getattr(r, 'flow', '')))
            status_str = str(getattr(getattr(r, 'status', None), 'value', getattr(r, 'status', '')))
            out_obj = getattr(r, 'output', None)
            if flow_str == 'F-B' and status_str == 'ok' and isinstance(out_obj, dict):
                sid = str(getattr(r, 'segment_id', None) or out_obj.get('segment_id') or 's1')
                fb_map[sid] = out_obj

        return cls(
            outcome=outcome,
            report=report,
            state=state,
            segments_by_id=segs_by_id,
            inquiries_by_id=inqs_by_id,
            candidate_alias_by_seg=alias_by_seg,
            quote_lines_by_no=qlines,
            fb_by_seg=fb_map,
            min_confidence=float(min_confidence),
        )

    def resolve_target_ref(self, segment_id: str, target_ref: str | None) -> str | None:
        if target_ref is None:
            return None
        amap = self.candidate_alias_by_seg.get(segment_id) or {}
        return amap.get(str(target_ref), str(target_ref))


def _seg_status_str(seg: SegmentReport | None) -> str:
    if seg is None:
        return 'MISSING'
    return str(getattr(seg.status, 'value', seg.status))


def _quote_bond_id(code: Any, name: Any) -> tuple[str | None, str | None]:
    c = split_code_market(str(code))[0] if code else None
    n = re.sub(r'\s+|\([^()]*\)|（[^（）]*）|BC$', '', str(name or '')).upper() or None
    return c, n


def find_duplicate_quote(qd: dict[str, Any], quotes: list[dict[str, Any]]) -> dict[str, Any] | None:
    """F-C 补抽行与已有行情去重：同一只券（券码优先，否则规范化券名）+ 同方向 + 同价 + 同量（双方都给出量时）。
    候选行给出的每一侧都与某条已有行情一致即视为重复。"""
    c1, n1 = _quote_bond_id(qd.get('bond_code'), qd.get('bond_name'))
    sides = [s for s in ('bid', 'ofr') if qd.get(f'{s}_yield_pct') is not None or qd.get(f'{s}_volume_wan') is not None]
    if not sides or not (c1 or n1):
        return None
    for q in quotes or []:
        if not isinstance(q, dict):
            continue
        qf = q.get('fields') if isinstance(q.get('fields'), dict) else q
        c2, n2 = _quote_bond_id(qf.get('bond_code'), qf.get('bond_name'))
        same_bond = (c1 and c2 and c1 == c2) or ((not (c1 and c2)) and n1 and n2 and n1 == n2)
        if not same_bond:
            continue
        ok = True
        for s in sides:
            y1, y2 = qd.get(f'{s}_yield_pct'), qf.get(f'{s}_yield_pct')
            v1, v2 = qd.get(f'{s}_volume_wan'), qf.get(f'{s}_volume_wan')
            if y1 is not None and (y2 is None or not _num_eq(float(y1), float(y2))):
                ok = False
                break
            if v1 is not None and v2 is not None and not _num_eq(float(v1), float(v2)):
                ok = False
                break
            if y1 is None and v1 is not None and v2 is None:
                ok = False
                break
        if ok:
            return q
    return None


def gate_g1(patch: CandidatePatch, ctx: MergeContext) -> GateVerdict:
    """G1：片段必须处于开放状态，且规则已写入字段永远只读。"""
    if patch.action not in _ALLOWED_ACTIONS:
        return GateVerdict(True)
    if patch.action == 'ADD_QUOTE_LINE':
        line_no = (patch.value or {}).get('line_no') if isinstance(patch.value, dict) else patch.target_ref
        try:
            lno = int(line_no)
        except (TypeError, ValueError):
            return GateVerdict(False, 'G1_SEGMENT_NOT_OPEN', 'missing quote residual line_no')
        if lno not in ctx.quote_lines_by_no:
            return GateVerdict(False, 'G1_SEGMENT_NOT_OPEN', f'line_no={lno} not in quote_residual_lines')
        existing = list(((ctx.outcome.result if ctx.outcome is not None else {}) or {}).get('quote_results') or [])
        dup = find_duplicate_quote(patch.value if isinstance(patch.value, dict) else {}, existing)
        if dup is not None:
            return GateVerdict(False, 'G1_DUPLICATE_QUOTE', f"quote line duplicates rule quote {dup.get('quote_id')}")
        return GateVerdict(True)

    seg = ctx.segments_by_id.get(patch.segment_id)
    st = _seg_status_str(seg)
    if seg is None:
        return GateVerdict(False, 'G1_SEGMENT_NOT_OPEN', f'segment {patch.segment_id} not found')
    # 单要素应答（价格OK/价可以/量没问题…）不算确认成交：模型给的确认标签与任何写槽一律否决（docs/应答语语义口径.md 第 2 节第 1 条）
    if _is_partial_element_ack(seg.text or '') and (
        patch.action in ('FILL_SLOT', 'NEW_INQUIRY')
        or (patch.action == 'SET_SPEECH_ACT' and str(patch.value or '') in ('PURE_CONFIRM', 'PARTIAL_CONFIRM', 'QUOTE_PROPOSE'))
    ):
        return GateVerdict(False, 'G1_PARTIAL_ELEMENT_ACK', f'partial element ack {seg.text!r} cannot confirm or write slots')
    if st == 'HARD_GATED':
        return GateVerdict(False, 'G1_SEGMENT_NOT_OPEN', f'segment {patch.segment_id} is HARD_GATED ({seg.gate_reason})')
    if st not in ('UNRESOLVED', 'AMBIGUOUS'):
        return GateVerdict(False, 'G1_SEGMENT_NOT_OPEN', f'segment {patch.segment_id} status={st} is not open')

    if patch.action == 'FILL_SLOT' and patch.field:
        seg_allowed = set(seg.allowed_fields if (seg and seg.allowed_fields) else allowed_fields_for(ctx.report.direction))
        if patch.field in seg_allowed:
            tref = ctx.resolve_target_ref(patch.segment_id, patch.target_ref)
            inq = ctx.inquiries_by_id.get(tref or '')
            if inq is not None:
                cur_val = (inq.get('fields') or {}).get(patch.field)
                if cur_val is not None and cur_val != '':
                    return GateVerdict(False, 'G1_RULE_FIELD_READONLY', f'field {patch.field} already populated by rule: {cur_val!r}')
            if patch.field in (seg.written_fields or []):
                return GateVerdict(False, 'G1_RULE_FIELD_READONLY', f'field {patch.field} written in current turn by rule')
    return GateVerdict(True)


def gate_g2(patch: CandidatePatch, ctx: MergeContext) -> GateVerdict:
    """G2：发言方单侧槽位白名单隔离。"""
    if patch.action not in ('FILL_SLOT', 'NEW_INQUIRY'):
        return GateVerdict(True)
    seg = ctx.segments_by_id.get(patch.segment_id)
    allowed = set(seg.allowed_fields if (seg and seg.allowed_fields) else allowed_fields_for(ctx.report.direction))
    if not patch.field or patch.field not in allowed:
        return GateVerdict(False, 'G2_WRONG_SIDE', f'field {patch.field!r} forbidden for direction={ctx.report.direction}')
    return GateVerdict(True)


def gate_g3(patch: CandidatePatch, ctx: MergeContext) -> GateVerdict:
    """G3：原文证据逐字落地、禁止消费已遮罩 token、禁止占位符与期限冒充收益率、校验值与证据一致性。"""
    if patch.action not in _ALLOWED_ACTIONS:
        return GateVerdict(True)
    ev = str(patch.evidence or '').strip()
    if not ev:
        return GateVerdict(False, 'G3_NO_EVIDENCE', 'empty evidence')

    if _PLACEHOLDER_RE.search(ev):
        return GateVerdict(False, 'G3_PLACEHOLDER', f'placeholder in evidence: {ev!r}')
    if isinstance(patch.value, str) and _PLACEHOLDER_RE.search(patch.value):
        return GateVerdict(False, 'G3_PLACEHOLDER', f'placeholder in value: {patch.value!r}')
    if isinstance(patch.value, dict):
        for dv in patch.value.values():
            if isinstance(dv, str) and _PLACEHOLDER_RE.search(dv):
                return GateVerdict(False, 'G3_PLACEHOLDER', f'placeholder in quote value: {dv!r}')

    if patch.action == 'ADD_QUOTE_LINE':
        val_d = patch.value if isinstance(patch.value, dict) else {}
        lno = int(val_d.get('line_no') or patch.target_ref or 0)
        line_txt = ctx.quote_lines_by_no.get(lno, '')
        ev_parts = [p.strip() for p in ev.split('|') if p.strip()] if '|' in ev else [ev]
        for ep in ev_parts:
            if ep not in line_txt:
                return GateVerdict(False, 'G3_NO_EVIDENCE', f'evidence {ep!r} not in quote line')
        for vk in ('bid_volume_wan', 'ofr_volume_wan'):
            if val_d.get(vk) is not None:
                # 至少有一个片段或整行可还原出该数量
                v_ev = str((patch.meta or {}).get(f'{vk}_evidence') or ev)
                parsed_v = parse_evidence_volume_wan(v_ev)
                if parsed_v is None or not _num_eq(parsed_v, val_d[vk]):
                    return GateVerdict(False, 'G3_EVIDENCE_VALUE_MISMATCH', f'{vk}={val_d[vk]} mismatch evidence {v_ev!r}')
        return GateVerdict(True)

    seg = ctx.segments_by_id.get(patch.segment_id)
    if seg is None:
        return GateVerdict(False, 'G3_NO_EVIDENCE', 'missing segment')

    if ev not in (seg.text or ''):
        return GateVerdict(False, 'G3_NO_EVIDENCE', f'evidence {ev!r} not verbatim in segment text')

    if seg.consumed and ev not in (seg.residual_masked or ''):
        return GateVerdict(False, 'G3_EVIDENCE_IN_MASKED', f'evidence {ev!r} was already consumed and masked by rules')

    if patch.action == 'SET_SPEECH_ACT':
        lbl = str(patch.value or '')
        if lbl in ('PURE_CONFIRM', 'PARTIAL_CONFIRM'):
            if not (
                re.search(r'[好行可成定妥点拿要收给来按照拍干]', ev)
                or re.search(r'(?<![A-Za-z])(?:ok+|okk+|done)(?![A-Za-z])', ev, re.I)
            ):
                return GateVerdict(False, 'G3_EVIDENCE_VALUE_MISMATCH', f'confirm label lacks valid confirm token in {ev!r}')
        return GateVerdict(True)

    field = patch.field
    val = patch.value[field] if (patch.action == 'NEW_INQUIRY' and isinstance(patch.value, dict) and field) else patch.value

    if field in ('yield_pct', 'counter_yield_pct'):
        if re.search(r'估值|bp|[+-]\s*\d', ev, re.I) and not re.fullmatch(r'\d+\.\d+\*{0,2}%?', ev):
            return GateVerdict(False, 'G3_EVIDENCE_VALUE_MISMATCH', f'relative valuation expression {ev!r} not allowed as raw yield evidence')
        if re.search(r'\d+(?:\.\d+)?\s*[YDyd年天]', ev):
            return GateVerdict(False, 'G3_TENOR_AS_YIELD', f'tenor token {ev!r} used as yield')
        idx_ev = (seg.text or '').find(ev)
        if idx_ev >= 0:
            after_ch = (seg.text or '')[idx_ev + len(ev): idx_ev + len(ev) + 2].lstrip()
            if after_ch[:1] in ('Y', 'y', 'D', 'd', '年', '天') and re.fullmatch(r'\d+(?:\.\d+)?', ev):
                return GateVerdict(False, 'G3_TENOR_AS_YIELD', f'evidence {ev!r} followed by tenor unit')
        m_num = re.search(r'\d+(?:\.\d+)?', ev)
        if not m_num:
            return GateVerdict(False, 'G3_EVIDENCE_VALUE_MISMATCH', f'no numeric yield in evidence {ev!r}')
        ev_num = float(m_num.group(0))
        if not _num_eq(ev_num, val):
            return GateVerdict(False, 'G3_EVIDENCE_VALUE_MISMATCH', f'yield {val!r} != evidence {ev_num!r}')

    elif field in ('volume_wan', 'counter_volume_wan'):
        parsed_vol = parse_evidence_volume_wan(ev)
        if parsed_vol is None or not _num_eq(parsed_vol, val):
            return GateVerdict(False, 'G3_EVIDENCE_VALUE_MISMATCH', f'volume {val!r} != parsed evidence {parsed_vol!r} ({ev!r})')

    elif field in ('settlement_raw', 'our_account_raw', 'exercise_flag'):
        if str(val or '').strip() not in ev and ev not in str(val or '').strip():
            return GateVerdict(False, 'G3_EVIDENCE_VALUE_MISMATCH', f'{field} value {val!r} != evidence {ev!r}')

    return GateVerdict(True)


def gate_g4(patch: CandidatePatch, ctx: MergeContext) -> GateVerdict:
    """G4：业务值域范围、无单位小整数禁作数量、双边盘口不倒挂及原词逐字校验。"""
    if patch.action not in _ALLOWED_ACTIONS or patch.action == 'SET_SPEECH_ACT':
        return GateVerdict(True)

    if patch.action == 'ADD_QUOTE_LINE':
        qd = patch.value if isinstance(patch.value, dict) else {}
        by, oy = qd.get('bid_yield_pct'), qd.get('ofr_yield_pct')
        bv, ov = qd.get('bid_volume_wan'), qd.get('ofr_volume_wan')
        for y in (by, oy):
            if y is not None and (not isinstance(y, (int, float)) or not math.isfinite(float(y)) or not (0.3 <= float(y) <= 15.0)):
                return GateVerdict(False, 'G4_OUT_OF_RANGE', f'quote yield out of range: {y!r}')
        if by is not None and oy is not None and float(by) < float(oy):
            return GateVerdict(False, 'G4_OUT_OF_RANGE', f'swapped quote yields: bid {by} < ofr {oy}')
        for v in (bv, ov):
            if v is not None and (not isinstance(v, (int, float)) or not math.isfinite(float(v)) or not (0.0 < float(v) <= 500000.0)):
                return GateVerdict(False, 'G4_OUT_OF_RANGE', f'quote volume out of range: {v!r}')
        return GateVerdict(True)

    seg = ctx.segments_by_id.get(patch.segment_id)
    field = patch.field
    val = patch.value[field] if (patch.action == 'NEW_INQUIRY' and isinstance(patch.value, dict) and field) else patch.value
    ev = str(patch.evidence or '').strip()

    if field in ('yield_pct', 'counter_yield_pct'):
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(float(val)):
            return GateVerdict(False, 'G4_OUT_OF_RANGE', f'non-finite yield: {val!r}')
        if not (0.3 <= float(val) <= 15.0):
            return GateVerdict(False, 'G4_OUT_OF_RANGE', f'yield {val} outside [0.3, 15.0]')

    elif field in ('volume_wan', 'counter_volume_wan'):
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(float(val)):
            return GateVerdict(False, 'G4_OUT_OF_RANGE', f'non-finite volume: {val!r}')
        if re.fullmatch(r'\d{1,3}', ev) and float(val) < 500.0:
            return GateVerdict(False, 'G4_BARE_SMALL_INT', f'bare small integer {ev!r} forbidden as volume_wan')
        has_vol_unit = bool(re.search(r'(?:kw|ed|k|w|e|千万|百万|亿|万|元)', ev, re.I))
        lower_v = 0.0 if has_vol_unit else 100.0
        if not (lower_v < float(val) <= 500000.0 if has_vol_unit else (lower_v <= float(val) <= 500000.0)):
            return GateVerdict(False, 'G4_OUT_OF_RANGE', f'volume {val} outside [{lower_v:g}, 500000]')

    elif field in ('settlement_raw', 'our_account_raw'):
        sval = str(val or '').strip()
        if not sval or (seg is not None and sval not in (seg.text or '')):
            return GateVerdict(False, 'G4_NOT_VERBATIM', f'{field}={sval!r} not verbatim in text')

    elif field == 'exercise_flag':
        if val not in ('行权', '到期') or (seg is not None and str(val) not in (seg.text or '')):
            return GateVerdict(False, 'G4_OUT_OF_RANGE', f'invalid exercise_flag: {val!r}')

    elif field == 'our_direction':
        if val not in ('bid', 'ofr'):
            return GateVerdict(False, 'G4_OUT_OF_RANGE', f'invalid our_direction: {val!r}')

    return GateVerdict(True)


def gate_g5(patch: CandidatePatch, ctx: MergeContext) -> GateVerdict:
    """G5：券码格式、同券锚点一致性及目标候选集白名单校验。"""
    if patch.action not in _ALLOWED_ACTIONS or patch.action == 'SET_SPEECH_ACT':
        return GateVerdict(True)

    if patch.action == 'ADD_QUOTE_LINE':
        qd = patch.value if isinstance(patch.value, dict) else {}
        bcode = qd.get('bond_code')
        bname = qd.get('bond_name')
        if bcode is not None:
            if not isinstance(bcode, str) or not _BOND_CODE_RE.fullmatch(bcode.strip()):
                return GateVerdict(False, 'G5_BAD_BOND_CODE', f'invalid quote bond_code: {bcode!r}')
        if not bcode and not bname:
            return GateVerdict(False, 'G5_BAD_BOND_CODE', 'quote line lacks both bond_code and bond_name')
        return GateVerdict(True)

    seg = ctx.segments_by_id.get(patch.segment_id)
    if patch.action == 'FILL_SLOT':
        resolved_ref = ctx.resolve_target_ref(patch.segment_id, patch.target_ref)
        cand_refs = {str(c.target_ref) for c in (seg.candidates if seg else [])}
        if not resolved_ref or resolved_ref not in cand_refs:
            return GateVerdict(False, 'G5_TARGET_NOT_CANDIDATE', f'target {patch.target_ref!r} not in live candidates {sorted(cand_refs)}')

    if patch.field == 'bond_code':
        bcode_str = str(patch.value or '').strip()
        if not _BOND_CODE_RE.fullmatch(bcode_str):
            return GateVerdict(False, 'G5_BAD_BOND_CODE', f'bond_code {bcode_str!r} is not a valid 6-9 digit code')
        clean_code, _ = split_code_market(bcode_str)
        resolved_ref = ctx.resolve_target_ref(patch.segment_id, patch.target_ref)
        inq = ctx.inquiries_by_id.get(resolved_ref or '')
        target_name = str((inq.get('fields') or {}).get('bond_name') or '').strip() if inq else ''
        # 检查是否借用了会话中另一只不同简称债券的券码（如 MQ-13 把 25延安01 的 258813 填到 25赤壁01）
        for anc in (ctx.state.get('bond_anchors') or {}).values():
            if not isinstance(anc, dict):
                continue
            anc_c, _ = split_code_market(str(anc.get('bond_code') or ''))
            anc_n = str(anc.get('bond_name') or '').strip()
            if anc_c and anc_c == clean_code and anc_n and target_name and anc_n != target_name:
                return GateVerdict(False, 'G5_CODE_NAME_MISMATCH', f'code {clean_code} belongs to {anc_n}, not {target_name}')
        if seg is not None and clean_code not in (seg.text or ''):
            # 若原文未直接写出该代码，必须在会话锚点中存在与目标简称严格同名的代码映射
            matched_same = any(
                isinstance(anc, dict)
                and split_code_market(str(anc.get('bond_code') or ''))[0] == clean_code
                and str(anc.get('bond_name') or '').strip() == target_name
                for anc in (ctx.state.get('bond_anchors') or {}).values()
            )
            if not matched_same:
                return GateVerdict(False, 'G5_CODE_NAME_MISMATCH', f'code {clean_code} not grounded in text or same-bond anchor')

    return GateVerdict(True)


def gate_g6(patch: CandidatePatch, ctx: MergeContext) -> GateVerdict:
    """G6：已结案询价禁改、已有方向禁改、方向仅接受字面 bid/ofr、禁止隐式状态跃迁。"""
    if patch.action not in ('FILL_SLOT', 'NEW_INQUIRY'):
        return GateVerdict(True)

    if patch.action == 'FILL_SLOT':
        resolved_ref = ctx.resolve_target_ref(patch.segment_id, patch.target_ref)
        inq = ctx.inquiries_by_id.get(resolved_ref or '')
        if inq is None:
            return GateVerdict(False, 'G6_TARGET_CLOSED', f'inquiry {patch.target_ref!r} not found')
        if inq.get('status') in _CLOSED_STATUSES or inq.get('deal_locked'):
            return GateVerdict(False, 'G6_TARGET_CLOSED', f'inquiry {resolved_ref} is closed/locked ({inq.get("status")})')
        if patch.field == 'our_direction' and (inq.get('fields') or {}).get('our_direction'):
            return GateVerdict(False, 'G6_DIRECTION_LOCKED', 'our_direction already locked')

    if patch.field == 'our_direction':
        ev = str(patch.evidence or '')
        if not re.search(r'(?<![A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])', ev, re.I):
            return GateVerdict(False, 'G6_DIRECTION_VERB_ONLY', f'our_direction evidence {ev!r} lacks literal bid/ofr')

    if patch.speech_act in ('PURE_CONFIRM', 'CANCEL_INTENT') and patch.action == 'FILL_SLOT' and patch.field in ('yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan'):
        if patch.speech_act == 'CANCEL_INTENT':
            return GateVerdict(False, 'G6_IMPLIES_TRANSITION', 'CANCEL_INTENT cannot fill price/volume slots')

    return GateVerdict(True)


def gate_g7(patch: CandidatePatch, ctx: MergeContext) -> GateVerdict:
    """G7：动作白名单与片段硬门闩复核（禁止模型直接建成交、撤单或在 CANCEL 意图中填槽）。"""
    if patch.action not in _ALLOWED_ACTIONS:
        return GateVerdict(False, 'G7_ACTION_FORBIDDEN', f'action {patch.action!r} is forbidden for LLM')
    if patch.speech_act == 'CANCEL_INTENT' and patch.action in ('FILL_SLOT', 'NEW_INQUIRY'):
        return GateVerdict(False, 'G7_ACTION_FORBIDDEN', 'CANCEL_INTENT speech_act cannot write slots')
    if patch.action != 'ADD_QUOTE_LINE':
        seg = ctx.segments_by_id.get(patch.segment_id)
        if seg is not None and (_seg_status_str(seg) == 'HARD_GATED' or bool(seg.gate_reason)):
            return GateVerdict(False, 'G7_SEGMENT_HARD_GATED', f'segment {patch.segment_id} is hard-gated')
    return GateVerdict(True)


def gate_g8(patch: CandidatePatch, ctx: MergeContext) -> GateVerdict:
    """G8：最低置信度阈值（< min_confidence 拒绝）、F-B 标签自洽性、新建询价 F-A/F-B 双流一致。"""
    conf = patch.confidence
    if conf is None or not isinstance(conf, (int, float)) or float(conf) < ctx.min_confidence:
        return GateVerdict(False, 'G8_LOW_CONFIDENCE', f'confidence {conf!r} < {ctx.min_confidence}')

    if patch.action == 'SET_SPEECH_ACT':
        meta = patch.meta or {}
        lbl = str(patch.value or '')
        if lbl in ('PURE_CONFIRM', 'PARTIAL_CONFIRM', 'QUOTE_PROPOSE') and (
            meta.get('negated') or meta.get('question') or meta.get('conditional')
        ):
            return GateVerdict(False, 'G8_LABEL_INCONSISTENT', f'label {lbl} conflicts with negated/question/conditional flags')

    if patch.action == 'NEW_INQUIRY':
        fb = ctx.fb_by_seg.get(patch.segment_id)
        if not fb:
            return GateVerdict(False, 'G8_FLOW_DISAGREE', 'NEW_INQUIRY requires F-B confirmation')
        fb_conf = fb.get('confidence')
        if (
            fb.get('label') != 'QUOTE_PROPOSE'
            or fb.get('negated')
            or fb.get('question')
            or fb.get('conditional')
            or not isinstance(fb_conf, (int, float))
            or float(fb_conf) < ctx.min_confidence
        ):
            return GateVerdict(False, 'G8_FLOW_DISAGREE', f'F-B output {fb.get("label")!r} disagrees with NEW_INQUIRY')

    return GateVerdict(True)


GATES: tuple[tuple[str, Callable[[CandidatePatch, MergeContext], GateVerdict]], ...] = (
    ('G1', gate_g1),
    ('G2', gate_g2),
    ('G3', gate_g3),
    ('G4', gate_g4),
    ('G5', gate_g5),
    ('G6', gate_g6),
    ('G7', gate_g7),
    ('G8', gate_g8),
)


def _rule_value_for_patch(patch: CandidatePatch, ctx: MergeContext) -> Any:
    if patch.action == 'FILL_SLOT' and patch.field:
        tref = ctx.resolve_target_ref(patch.segment_id, patch.target_ref)
        inq = ctx.inquiries_by_id.get(tref or '')
        if inq is not None:
            return (inq.get('fields') or {}).get(patch.field)
    return None


def run_gates(patch: CandidatePatch, ctx: MergeContext, *, policy_mode: str = 'assist') -> Decision:
    """按 G1 -> G8 顺序短路执行门禁，返回完整 Decision。"""
    rule_val = _rule_value_for_patch(patch, ctx)
    llm_val = (
        patch.value.get(patch.field)
        if (patch.action == 'NEW_INQUIRY' and isinstance(patch.value, dict) and patch.field)
        else patch.value
    )
    resolved_ref = ctx.resolve_target_ref(patch.segment_id, patch.target_ref) if patch.action != 'ADD_QUOTE_LINE' else str(patch.target_ref or '')
    passed: list[str] = []
    for gate_name, gate_fn in GATES:
        verdict = gate_fn(patch, ctx)
        if not verdict.ok:
            return Decision(
                patch_id=patch.patch_id,
                flow=patch.flow,
                segment_id=patch.segment_id,
                target_ref=resolved_ref,
                field=patch.field,
                action=patch.action,
                rule_value=rule_val,
                llm_value=llm_val,
                final_value=rule_val,
                source='rule',
                accepted=False,
                applied=False,
                policy_mode=policy_mode,
                gates_passed=passed,
                reject_gate=gate_name,
                reject_code=verdict.code,
                reject_detail=verdict.detail,
            )
        passed.append(gate_name)

    will_apply = (policy_mode == 'assist')
    return Decision(
        patch_id=patch.patch_id,
        flow=patch.flow,
        segment_id=patch.segment_id,
        target_ref=resolved_ref,
        field=patch.field,
        action=patch.action,
        rule_value=rule_val,
        llm_value=llm_val,
        final_value=llm_val if will_apply else rule_val,
        source='llm' if will_apply else 'rule',
        accepted=True,
        applied=will_apply,
        policy_mode=policy_mode,
        gates_passed=passed,
        reject_gate=None,
        reject_code=None,
        reject_detail=None,
    )


@dataclasses.dataclass
class MergeOutcome:
    result: dict[str, Any]
    state: dict[str, Any]
    decisions: list[Decision] = dataclasses.field(default_factory=list)
    review_flags: list[ReviewFlag] = dataclasses.field(default_factory=list)
    hints_applied: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    applied_fields: set[str] = dataclasses.field(default_factory=set)
    shadow_result: dict[str, Any] | None = None


class MergeArbiter:
    """将 F-A / F-B / F-C 的候选输出归一化为 CandidatePatch，执行 G1–G8 + G8 多补丁冲突仲裁，并产出风险标记。"""

    def __init__(self, *, min_confidence: float = 0.8, rule_engine: RuleEngine | None = None) -> None:
        self.min_confidence = float(min_confidence)
        self.rule_engine = rule_engine or RuleEngine()

    def _extract_patches(self, report: ParseReport, flow_results: list[Any]) -> list[CandidatePatch]:
        patches: list[CandidatePatch] = []
        for res in flow_results or []:
            flow = str(getattr(getattr(res, 'flow', None), 'value', getattr(res, 'flow', '')))
            status = str(getattr(getattr(res, 'status', None), 'value', getattr(res, 'status', '')))
            out = getattr(res, 'output', None)
            run_id = getattr(res, 'run_id', None)
            if status != 'ok' or not isinstance(out, dict):
                continue

            if flow == 'F-A':
                seg_id = str(getattr(res, 'segment_id', None) or out.get('segment_id') or 's1')
                for ev_idx, ev in enumerate(out.get('events') or []):
                    if not isinstance(ev, dict):
                        continue
                    tref = ev.get('target_ref')
                    act = str(ev.get('speech_act') or 'QUOTE_PROPOSE')
                    ev_conf = ev.get('confidence')
                    fields = ev.get('fields') if isinstance(ev.get('fields'), dict) else {}
                    for fk, fobj in fields.items():
                        if not isinstance(fobj, dict):
                            continue
                        norm_field = LLM_FIELD_ALIASES.get(fk, fk)
                        f_conf = fobj.get('confidence')
                        eff_conf = min(float(f_conf), float(ev_conf)) if (isinstance(f_conf, (int, float)) and isinstance(ev_conf, (int, float))) else f_conf
                        is_new = (tref == 'NEW')
                        patches.append(CandidatePatch(
                            patch_id=f'F-A:{seg_id}:{ev_idx}:{norm_field}',
                            flow='F-A',
                            category='residual_slots',
                            segment_id=seg_id,
                            action='NEW_INQUIRY' if is_new else 'FILL_SLOT',
                            target_kind='new' if is_new else 'inquiry',
                            target_ref=None if is_new else tref,
                            field=norm_field,
                            llm_field=fk,
                            value=({norm_field: fobj.get('value')} if is_new else fobj.get('value')),
                            evidence=fobj.get('evidence'),
                            confidence=eff_conf,
                            speech_act=act,
                            run_id=run_id,
                        ))

            elif flow == 'F-B':
                seg_id = str(getattr(res, 'segment_id', None) or out.get('segment_id') or 's1')
                lbl = str(out.get('label') or 'OTHER')
                if lbl in ('OTHER', 'HOLD_CHAT'):
                    continue
                patches.append(CandidatePatch(
                    patch_id=f'F-B:{seg_id}:0:label',
                    flow='F-B',
                    category='speech_act',
                    segment_id=seg_id,
                    action='SET_SPEECH_ACT',
                    target_kind='segment',
                    target_ref=seg_id,
                    field=None,
                    llm_field=None,
                    value=lbl,
                    evidence=out.get('evidence'),
                    confidence=out.get('confidence'),
                    speech_act=lbl,
                    run_id=run_id,
                    meta={
                        'negated': bool(out.get('negated')),
                        'question': bool(out.get('question')),
                        'conditional': bool(out.get('conditional')),
                        'carries_params': bool(out.get('carries_params')),
                    },
                ))

            elif flow == 'F-C':
                quotes = out.get('quotes') or []
                line_counts: dict[int, int] = {}
                for q in quotes:
                    if isinstance(q, dict) and q.get('kind') == 'QUOTE' and isinstance(q.get('line_no'), int):
                        line_counts[q['line_no']] = line_counts.get(q['line_no'], 0) + 1
                for q_idx, q in enumerate(quotes):
                    if not isinstance(q, dict) or q.get('kind') != 'QUOTE':
                        continue
                    lno = int(q.get('line_no') or (q_idx + 1))

                    def _unwrap(cell: Any) -> tuple[Any, str]:
                        if isinstance(cell, dict):
                            return cell.get('value'), str(cell.get('evidence') or '').strip()
                        return None, ''

                    bc, bc_ev = _unwrap(q.get('bond_code'))
                    bn, bn_ev = _unwrap(q.get('bond_name'))
                    by, by_ev = _unwrap(q.get('bid_yield_pct'))
                    bv, bv_ev = _unwrap(q.get('bid_volume_wan'))
                    oy, oy_ev = _unwrap(q.get('ofr_yield_pct'))
                    ov, ov_ev = _unwrap(q.get('ofr_volume_wan'))
                    ex, ex_ev = _unwrap(q.get('exercise_flag'))

                    evs = [x for x in (bc_ev, bn_ev, by_ev, bv_ev, oy_ev, ov_ev, ex_ev) if x]
                    q_val = {
                        'line_no': lno,
                        'bond_code': bc,
                        'bond_name': bn,
                        'bid_yield_pct': by,
                        'bid_volume_wan': bv,
                        'ofr_yield_pct': oy,
                        'ofr_volume_wan': ov,
                        'exercise_flag': ex,
                    }
                    patches.append(CandidatePatch(
                        patch_id=f'F-C:line{lno}:{q_idx}:quote_line',
                        flow='F-C',
                        category='quote_residual',
                        segment_id=f'line:{lno}',
                        action='ADD_QUOTE_LINE',
                        target_kind='quote_line',
                        target_ref=str(lno),
                        field='quote_line',
                        llm_field='quotes',
                        value=q_val,
                        evidence='|'.join(dict.fromkeys(evs)),
                        confidence=q.get('confidence'),
                        speech_act=None,
                        run_id=run_id,
                        meta={
                            'kind': q.get('kind'),
                            'multi_on_same_line': line_counts.get(lno, 1) > 1,
                            'bid_volume_wan_evidence': bv_ev,
                            'ofr_volume_wan_evidence': ov_ev,
                        },
                    ))
        return patches

    def _apply_accepted_to_copy(
        self,
        outcome: RuleOutcome,
        report: ParseReport,
        accepted_patches: list[tuple[CandidatePatch, Decision]],
    ) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]], set[str]]:
        base_result = copy.deepcopy(outcome.result)
        base_state = copy.deepcopy(outcome.state_after)
        base_result['state'] = base_state
        hints_applied: list[dict[str, Any]] = []
        applied_fields: set[str] = set()

        if not accepted_patches:
            return base_result, base_state, hints_applied, applied_fields

        # 1. 若有通过门禁的 F-B 言语行为提示（如 PURE_CONFIRM / STAND_FIRM），交回规则引擎确定性重跑
        fb_hints: list[dict[str, Any]] = []
        for p, d in accepted_patches:
            if p.action == 'SET_SPEECH_ACT' and p.value in ('PURE_CONFIRM', 'PARTIAL_CONFIRM', 'STAND_FIRM', 'QUESTION', 'HOLD_CHAT'):
                seg = next((s for s in report.segments if s.segment_id == p.segment_id), None)
                top_cand = seg.candidates[0].target_ref if (seg and seg.candidates) else None
                fb_hints.append({
                    'segment_id': p.segment_id,
                    'label': p.value,
                    'target_ref': top_cand,
                    'negated': bool((p.meta or {}).get('negated')),
                    'conditional': bool((p.meta or {}).get('conditional')),
                    'question': bool((p.meta or {}).get('question')),
                    'source_patch_id': p.patch_id,
                })
        if fb_hints:
            if isinstance(getattr(outcome, 'message', None), dict):
                # 用本次解析的完整原消息重跑（片段之外的成交单、行情等内容不能丢），提示按同样的片段编号生效
                msg_stub = copy.deepcopy(outcome.message)
                rerun_history = list(getattr(outcome, 'history', None) or [])
            else:
                msg_stub = {
                    'message_id': base_result.get('message_id') or report.message_id,
                    'conversation_id': base_result.get('conversation_id') or base_state.get('conversation_id') or 'mp',
                    'message_direction': report.direction,
                    'raw_text': '\n'.join(s.text for s in report.segments),
                    'message_time': (base_state.get('sources') or {}).get(str(report.message_id), {}).get('message_time'),
                    'sender_id': (base_state.get('sources') or {}).get(str(report.message_id), {}).get('sender_id'),
                }
                rerun_history = []
            rerun = self.rule_engine.run(
                msg_stub,
                outcome.state_before,
                rerun_history,
                hints=RuleHints(message_id=str(msg_stub.get('message_id') or report.message_id), speech_acts=fb_hints),
            )
            applied_ids = {str(hr.get('source_patch_id')) for hr in (rerun.hint_results or []) if hr.get('applied')}
            if applied_ids:
                base_result = copy.deepcopy(rerun.result)
                base_state = copy.deepcopy(rerun.state_after)
                base_result['state'] = base_state
                hints_applied.extend([hr for hr in (rerun.hint_results or []) if hr.get('applied')])

        # 2. 应用 F-A 的 FILL_SLOT 补槽（仅填写规则尚未填充的空槽位）
        inqs_by_id = {str(i.get('inquiry_id')): i for i in (base_state.get('inquiries') or []) if isinstance(i, dict)}
        mutated_inq_ids: set[str] = set()
        msg_time = (base_state.get('sources') or {}).get(str(report.message_id), {}).get('message_time')

        for p, d in accepted_patches:
            if p.action == 'FILL_SLOT' and p.field and d.target_ref in inqs_by_id:
                inq = inqs_by_id[d.target_ref]
                f = inq.setdefault('fields', {})
                if f.get(p.field) not in (None, ''):
                    continue
                if p.field == 'bond_code':
                    c_clean, c_mkt = split_code_market(str(p.value))
                    f['bond_code'] = c_clean
                    if not f.get('market'):
                        f['market'] = c_mkt or infer_market(c_clean)
                else:
                    f[p.field] = p.value
                if p.field == 'volume_wan' and isinstance(p.value, (int, float)):
                    filled_v = float(f.get('filled_volume_wan') or 0.0)
                    f['remaining_volume_wan'] = max(0.0, float(p.value) - filled_v)
                if p.field == 'settlement_raw':
                    enrich_delivery_date_fields(f, msg_time)
                _enrich_inquiry_bid_ofr_highlight(inq)
                mutated_inq_ids.add(inq['inquiry_id'])
                applied_fields.add(p.field)

            elif p.action == 'ADD_QUOTE_LINE' and isinstance(p.value, dict):
                qd = p.value
                bcode_clean, bmkt = split_code_market(str(qd.get('bond_code') or '')) if qd.get('bond_code') else (None, None)
                side = 'bilateral' if (qd.get('bid_yield_pct') is not None and qd.get('ofr_yield_pct') is not None) else (
                    'bid' if qd.get('bid_yield_pct') is not None else 'ofr'
                )
                q_single = {
                    'bond_code': bcode_clean,
                    'market': bmkt or (infer_market(bcode_clean) if bcode_clean else None),
                    'bond_name': qd.get('bond_name'),
                    'tenor_raw': None,
                    'exercise_flag': qd.get('exercise_flag'),
                    'quote_side': side,
                    'bid_yield_pct': qd.get('bid_yield_pct'),
                    'ofr_yield_pct': qd.get('ofr_yield_pct'),
                    'bid_volume_wan': qd.get('bid_volume_wan'),
                    'ofr_volume_wan': qd.get('ofr_volume_wan'),
                    'bid_volume_parts_wan': [qd['bid_volume_wan']] if qd.get('bid_volume_wan') else [],
                    'ofr_volume_parts_wan': [qd['ofr_volume_wan']] if qd.get('ofr_volume_wan') else [],
                    'yield_pct': qd.get('ofr_yield_pct') if qd.get('ofr_yield_pct') is not None else qd.get('bid_yield_pct'),
                    'volume_wan': qd.get('ofr_volume_wan') if qd.get('ofr_volume_wan') is not None else qd.get('bid_volume_wan'),
                    'net_price': None,
                    'full_price': None,
                    'valuation_cnbd': None,
                    'valuation_csi': None,
                    'coupon_pct': None,
                    'rating_raw': None,
                    'settlement_raw': None,
                    'broker_raw': None,
                    'price_notation': 'ABSOLUTE',
                    'raw_price_token': None,
                    'anchor_yield_pct': qd.get('ofr_yield_pct') or qd.get('bid_yield_pct'),
                    'tags': ['LLM_FC'],
                    'evidence_text': str(p.evidence or '')[:200],
                }
                msg_q = {
                    'message_id': report.message_id,
                    'conversation_id': base_state.get('conversation_id') or 'mp',
                    'message_direction': report.direction,
                    'message_time': msg_time,
                }
                # K1/K2: F-C 补抽的行情行只进行情簿与锚点，绝不新建询价单
                saved_inqs = copy.deepcopy(base_state.get('inquiries') or [])
                q_res_list = base_result.setdefault('quote_results', [])
                # 与本消息已有（含本轮先写入的）行情再去重一次，命中即丢弃
                if find_duplicate_quote(qd, q_res_list) is not None:
                    continue
                am_res_list = base_result.setdefault('amendment_results', [])
                cur_res_list = base_result.setdefault('current_results', [])
                intents_list = base_result.setdefault('message_intents', [])
                _ingest_market_quote(base_state, q_single, msg_q, q_res_list, am_res_list, cur_res_list, intents_list)
                base_state['inquiries'] = saved_inqs
                applied_fields.add('quote_line')

        if mutated_inq_ids:
            for list_key in ('current_results', 'final_results', 'message_items', 'business_records'):
                for item in base_result.get(list_key) or []:
                    if isinstance(item, dict) and item.get('inquiry_id') in mutated_inq_ids:
                        item['fields'] = copy.deepcopy(inqs_by_id[item['inquiry_id']]['fields'])
            tids = base_result.setdefault('message_analysis', {}).setdefault('target_inquiry_ids', [])
            for iid in mutated_inq_ids:
                if iid not in tids:
                    tids.append(iid)
                    cur_list = base_result.setdefault('current_results', [])
                    if not any(isinstance(x, dict) and x.get('inquiry_id') == iid for x in cur_list):
                        cur_list.append(copy.deepcopy(inqs_by_id[iid]))

        if mutated_inq_ids or hints_applied or ('quote_line' in applied_fields):
            packed = _spot_output_pack(base_result)
            res_packed = loads_workflow_object(packed['result_json'], 'result')
            st_packed = loads_workflow_object(packed['state_json'], 'state')
            res_packed['state'] = st_packed
            return res_packed, st_packed, hints_applied, applied_fields

        return base_result, base_state, hints_applied, applied_fields

    def arbitrate(
        self,
        outcome: RuleOutcome,
        report: ParseReport,
        flow_results: list[Any],
        policy: LlmPolicy,
        *,
        compute_shadow: bool = False,
    ) -> MergeOutcome:
        ctx = MergeContext.build(outcome, report, flow_results, min_confidence=self.min_confidence)
        patches = self._extract_patches(report, flow_results)
        decisions: list[Decision] = []
        review_flags: list[ReviewFlag] = []

        preliminary: list[tuple[CandidatePatch, Decision]] = []
        for p in patches:
            pmode = policy.mode(p.category) if p.category in ('residual_slots', 'speech_act', 'quote_residual', 'vision', 'review') else 'off'
            if pmode == 'off':
                continue
            dec = run_gates(p, ctx, policy_mode=pmode)
            preliminary.append((p, dec))

        # G8 多补丁同 (target_ref, field) 值冲突检测：同一槽位出现不同候选值时全部判 G8_VALUE_CONFLICT 拒绝
        by_slot: dict[tuple[str, str], list[Any]] = {}
        for p, dec in preliminary:
            if p.action == 'FILL_SLOT' and dec.target_ref and p.field:
                by_slot.setdefault((dec.target_ref, p.field), []).append(dec.llm_value)
        conflicted_slots: set[tuple[str, str]] = set()
        for slot_key, vals in by_slot.items():
            if len(vals) > 1 and any(not _num_eq(vals[0], v) for v in vals[1:]):
                conflicted_slots.add(slot_key)

        accepted_assist: list[tuple[CandidatePatch, Decision]] = []
        accepted_shadow: list[tuple[CandidatePatch, Decision]] = []
        for p, dec in preliminary:
            if dec.accepted and p.action == 'FILL_SLOT' and dec.target_ref and p.field and (dec.target_ref, p.field) in conflicted_slots:
                dec = dataclasses.replace(
                    dec,
                    final_value=dec.rule_value,
                    source='rule',
                    accepted=False,
                    applied=False,
                    gates_passed=[g for g in dec.gates_passed if g != 'G8'],
                    reject_gate='G8',
                    reject_code='G8_VALUE_CONFLICT',
                    reject_detail='multiple conflicting LLM values proposed for the same target slot',
                )
            decisions.append(dec)

            # 规则与大模型结果冲突风险标记：当模型提议值与规则既有非空值不同（G1_RULE_FIELD_READONLY）或写反槽位/越权冲突时登记风险标记
            if not dec.accepted:
                if dec.reject_code == 'G1_RULE_FIELD_READONLY' and dec.rule_value is not None and not _num_eq(dec.rule_value, dec.llm_value):
                    review_flags.append(ReviewFlag(
                        code='LLM_DISAGREE',
                        field=dec.field,
                        reason=f'大模型提议值 {dec.llm_value!r} 与规则解析值 {dec.rule_value!r} 冲突，已保留规则值',
                        evidence=str(p.evidence or ''),
                        rule_value=dec.rule_value,
                        suspected_value=dec.llm_value,
                        target_ref=dec.target_ref,
                        confidence=float(p.confidence or 0.0),
                        source=p.flow,
                    ))
                elif dec.reject_code in ('G2_WRONG_SIDE', 'G5_CODE_NAME_MISMATCH', 'G6_DIRECTION_LOCKED', 'G6_DIRECTION_VERB_ONLY', 'G8_VALUE_CONFLICT'):
                    review_flags.append(ReviewFlag(
                        code=f'RISK_RULE_LLM_CONFLICT:{dec.reject_code}',
                        field=dec.field,
                        reason=f'大模型输出与规则约束冲突（{dec.reject_code}）：{dec.reject_detail or ""}',
                        evidence=str(p.evidence or ''),
                        rule_value=dec.rule_value,
                        suspected_value=dec.llm_value,
                        target_ref=dec.target_ref,
                        confidence=float(p.confidence or 0.0),
                        source=p.flow,
                    ))
            else:
                if dec.applied:
                    accepted_assist.append((p, dec))
                accepted_shadow.append((p, dec))

        final_res, final_state, hints_applied, applied_fields = self._apply_accepted_to_copy(outcome, report, accepted_assist)

        # 若 F-B hint 重跑未实际生效，同步修正对应 Decision.applied
        if any(p.action == 'SET_SPEECH_ACT' for p, _ in accepted_assist) and not hints_applied:
            for idx, d in enumerate(decisions):
                if d.action == 'SET_SPEECH_ACT' and d.applied:
                    decisions[idx] = dataclasses.replace(d, applied=False, source='rule', final_value=d.rule_value)

        shadow_res: dict[str, Any] | None = None
        if compute_shadow and any(policy.mode(c) == 'shadow' for c in ('residual_slots', 'speech_act', 'quote_residual')):
            sim_res, _sim_st, _sh_hints, _sh_fields = self._apply_accepted_to_copy(outcome, report, accepted_shadow)
            shadow_res = sim_res

        return MergeOutcome(
            result=final_res,
            state=final_state,
            decisions=decisions,
            review_flags=review_flags,
            hints_applied=hints_applied,
            applied_fields=applied_fields,
            shadow_result=shadow_res,
        )
