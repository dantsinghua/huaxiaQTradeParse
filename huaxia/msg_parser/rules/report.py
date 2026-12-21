"""片段级解析报告（ParseReport / SegmentReport）与发言方写槽白名单。"""
from __future__ import annotations

import dataclasses
import re
from enum import Enum
from typing import Any

from .masking import mask_residual_with_tokens


class SegmentStatus(str, Enum):
    RESOLVED = 'RESOLVED'
    HARD_GATED = 'HARD_GATED'
    UNRESOLVED = 'UNRESOLVED'
    AMBIGUOUS = 'AMBIGUOUS'
    IGNORED = 'IGNORED'


class SpeechAct(str, Enum):
    QUOTE_PROPOSE = 'QUOTE_PROPOSE'
    SUPPLEMENT_ONLY = 'SUPPLEMENT_ONLY'
    PURE_CONFIRM = 'PURE_CONFIRM'
    PARTIAL_CONFIRM = 'PARTIAL_CONFIRM'
    QUESTION = 'QUESTION'
    HOLD_CHAT = 'HOLD_CHAT'
    STAND_FIRM = 'STAND_FIRM'
    CANCEL_INTENT = 'CANCEL_INTENT'
    UNKNOWN_ACT = 'UNKNOWN_ACT'
    OTHER = 'OTHER'


ALLOWED_FIELDS_SENT: tuple[str, ...] = (
    'bond_code',
    'our_direction',
    'exercise_flag',
    'settlement_raw',
    'our_account_raw',
    'yield_pct',
    'volume_wan',
)
ALLOWED_FIELDS_RECEIVED: tuple[str, ...] = (
    'bond_code',
    'exercise_flag',
    'counter_yield_pct',
    'counter_volume_wan',
)
LLM_FIELD_ALIASES: dict[str, str] = {
    'our_yield_pct': 'yield_pct',
    'our_volume_wan': 'volume_wan',
}
REVERSE_LLM_FIELD_ALIASES: dict[str, str] = {
    'yield_pct': 'our_yield_pct',
    'volume_wan': 'our_volume_wan',
}

_CLOSED_STATUSES = {'cancelled', 'filled', 'expired', 'withdrawn', 'superseded'}


def allowed_fields_for(direction: str | None) -> tuple[str, ...]:
    return ALLOWED_FIELDS_SENT if str(direction or 'received').strip().lower() == 'sent' else ALLOWED_FIELDS_RECEIVED


def llm_allowed_fields_for(direction: str | None) -> list[str]:
    return [REVERSE_LLM_FIELD_ALIASES.get(f, f) for f in allowed_fields_for(direction)]


@dataclasses.dataclass
class ConsumedToken:
    start: int
    end: int
    kind: str
    value: Any = None
    field: str | None = None
    side: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            'start': self.start,
            'end': self.end,
            'kind': self.kind,
            'value': self.value,
            'field': self.field,
            'side': self.side,
        }


@dataclasses.dataclass
class Candidate:
    target_kind: str
    target_ref: str
    bond_code: str | None = None
    bond_name: str | None = None
    our_direction: str | None = None
    status: str | None = None
    anchor_yield_pct: float | None = None
    last_proposer: str | None = None
    slots: dict[str, Any] = dataclasses.field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            'target_kind': self.target_kind,
            'target_ref': self.target_ref,
            'bond_code': self.bond_code,
            'bond_name': self.bond_name,
            'our_direction': self.our_direction,
            'status': self.status,
            'anchor_yield_pct': self.anchor_yield_pct,
            'last_proposer': self.last_proposer,
            'slots': dict(self.slots),
        }


@dataclasses.dataclass
class SegmentReport:
    segment_id: str
    text: str
    span: tuple[int, int]
    status: SegmentStatus
    speech_act: SpeechAct
    gate_reason: str | None = None
    consumed: list[ConsumedToken] = dataclasses.field(default_factory=list)
    residual_masked: str = ''
    masked_tokens: list[dict[str, str]] = dataclasses.field(default_factory=list)
    candidates: list[Candidate] = dataclasses.field(default_factory=list)
    target_refs: list[str] = dataclasses.field(default_factory=list)
    written_fields: list[str] = dataclasses.field(default_factory=list)
    allowed_fields: tuple[str, ...] = ()
    last_proposer: str | None = None
    needs_llm_fallback: bool = False
    llm_patch_allowed: bool = True
    is_quote_line: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            'segment_id': self.segment_id,
            'text': self.text,
            'span': list(self.span),
            'status': self.status.value if isinstance(self.status, Enum) else str(self.status),
            'speech_act': self.speech_act.value if isinstance(self.speech_act, Enum) else str(self.speech_act),
            'gate_reason': self.gate_reason,
            'consumed': [c.to_dict() for c in self.consumed],
            'residual_masked': self.residual_masked,
            'masked_tokens': list(self.masked_tokens),
            'candidates': [c.to_dict() for c in self.candidates],
            'target_refs': list(self.target_refs),
            'written_fields': list(self.written_fields),
            'allowed_fields': list(self.allowed_fields),
            'last_proposer': self.last_proposer,
            'needs_llm_fallback': bool(self.needs_llm_fallback),
            'llm_patch_allowed': bool(self.llm_patch_allowed),
            'is_quote_line': bool(self.is_quote_line),
        }


@dataclasses.dataclass
class ParseReport:
    message_id: str
    speaker: str
    direction: str
    fast_path: bool
    segments: list[SegmentReport] = dataclasses.field(default_factory=list)
    quote_residual_lines: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    has_image: bool = False
    security_blocked: bool = False
    hint_results: list[dict[str, Any]] = dataclasses.field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            'message_id': self.message_id,
            'speaker': self.speaker,
            'direction': self.direction,
            'fast_path': bool(self.fast_path),
            'segments': [s.to_dict() for s in self.segments],
            'quote_residual_lines': list(self.quote_residual_lines),
            'has_image': bool(self.has_image),
            'security_blocked': bool(self.security_blocked),
            'hint_results': list(self.hint_results),
        }


def _live_candidates_from_state(state: dict[str, Any], prefer_ids: list[str] | None = None) -> list[Candidate]:
    inqs = list(state.get('inquiries') or [])
    dealt_inq_ids = {str(d.get('inquiry_id')) for d in (state.get('deals') or []) if d.get('inquiry_id')}
    live: list[dict[str, Any]] = []
    for inq in inqs:
        if not isinstance(inq, dict):
            continue
        iid = str(inq.get('inquiry_id') or '')
        if not iid or inq.get('status') in _CLOSED_STATUSES or inq.get('deal_locked') or iid in dealt_inq_ids:
            continue
        live.append(inq)

    if prefer_ids:
        by_id = {str(i.get('inquiry_id')): i for i in live}
        ordered: list[dict[str, Any]] = []
        seen: set[str] = set()
        for pid in prefer_ids:
            if pid in by_id and pid not in seen:
                ordered.append(by_id[pid])
                seen.add(pid)
        for i in reversed(live):
            iid = str(i['inquiry_id'])
            if iid not in seen:
                ordered.append(i)
                seen.add(iid)
        selected = ordered[:5]
    else:
        selected = live[-5:]

    out: list[Candidate] = []
    for inq in selected:
        f = inq.get('fields') or {}
        out.append(Candidate(
            target_kind='inquiry',
            target_ref=str(inq['inquiry_id']),
            bond_code=f.get('bond_code'),
            bond_name=f.get('bond_name'),
            our_direction=f.get('our_direction'),
            status=inq.get('status'),
            anchor_yield_pct=f.get('anchor_yield_pct') or f.get('yield_pct') or f.get('counter_yield_pct'),
            last_proposer=inq.get('last_proposer'),
            slots={
                'yield_pct': f.get('yield_pct'),
                'volume_wan': f.get('volume_wan'),
                'counter_yield_pct': f.get('counter_yield_pct'),
                'counter_volume_wan': f.get('counter_volume_wan'),
            },
        ))
    return out


def _coerce_status(raw: Any) -> SegmentStatus:
    s = str(getattr(raw, 'value', raw) or 'RESOLVED').upper()
    return SegmentStatus[s] if s in SegmentStatus.__members__ else SegmentStatus.RESOLVED


def _coerce_act(raw: Any) -> SpeechAct:
    s = str(getattr(raw, 'value', raw) or 'UNKNOWN_ACT').upper()
    return SpeechAct[s] if s in SpeechAct.__members__ else SpeechAct.UNKNOWN_ACT


def build_parse_report(message: dict[str, Any], outcome: Any) -> ParseReport:
    """将 RuleEngine.run 捕获的片段记录整理为标准 ParseReport。"""
    mid = str(message.get('message_id') or '')
    direction = str(message.get('message_direction') or 'received').strip().lower()
    if direction not in ('sent', 'received'):
        direction = 'received'
    speaker = 'our' if direction == 'sent' else 'counter'
    allowed = allowed_fields_for(direction)

    res = outcome.result or {}
    state = outcome.state_after or res.get('state') or {}
    sec_blocked = (res.get('processing_status') == 'security_blocked')

    if sec_blocked:
        return ParseReport(
            message_id=mid,
            speaker=speaker,
            direction=direction,
            fast_path=True,
            segments=[
                SegmentReport(
                    segment_id='s1',
                    text=str(message.get('raw_text') or ''),
                    span=(0, len(str(message.get('raw_text') or ''))),
                    status=SegmentStatus.HARD_GATED,
                    speech_act=SpeechAct.HOLD_CHAT,
                    gate_reason='SECURITY_BLOCKED',
                    residual_masked='',
                    allowed_fields=allowed,
                    needs_llm_fallback=False,
                    llm_patch_allowed=False,
                )
            ],
            quote_residual_lines=[],
            has_image=False,
            security_blocked=True,
            hint_results=[],
        )

    records = list(getattr(outcome, 'segment_records', None) or [])
    seg_recs = [r for r in records if isinstance(r, dict) and r.get('kind') == 'segment']
    msg_recs = [r for r in records if isinstance(r, dict) and r.get('kind') == 'message']
    hint_recs = list(getattr(outcome, 'hint_results', None) or [])
    msg_meta = msg_recs[-1] if msg_recs else {}

    segments: list[SegmentReport] = []
    for idx, rec in enumerate(seg_recs, 1):
        txt = str(rec.get('text') or '')
        span_raw = rec.get('span') or [0, len(txt)]
        span = (int(span_raw[0]), int(span_raw[1])) if len(span_raw) >= 2 else (0, len(txt))
        consumed_objs: list[ConsumedToken] = []
        for c in rec.get('consumed') or []:
            if isinstance(c, dict):
                consumed_objs.append(ConsumedToken(
                    start=int(c.get('start', 0)),
                    end=int(c.get('end', 0)),
                    kind=str(c.get('kind') or 'num'),
                    value=c.get('value'),
                    field=c.get('field'),
                    side=c.get('side'),
                ))
        residual_str, masked_toks = mask_residual_with_tokens(txt, consumed_objs)
        pref_cands = [str(x) for x in (rec.get('candidate_refs') or []) if x]
        cands = _live_candidates_from_state(state, prefer_ids=pref_cands or None)
        status = _coerce_status(rec.get('status'))
        act = _coerce_act(rec.get('speech_act'))
        if status == SegmentStatus.HARD_GATED:
            cands_for_seg = cands
        else:
            cands_for_seg = cands
        is_q_line = bool(rec.get('is_quote_line', False))
        segments.append(SegmentReport(
            segment_id=str(rec.get('segment_id') or f's{idx}'),
            text=txt,
            span=span,
            status=status,
            speech_act=act,
            gate_reason=rec.get('gate_reason'),
            consumed=consumed_objs,
            residual_masked=residual_str,
            masked_tokens=masked_toks,
            candidates=cands_for_seg,
            target_refs=list(rec.get('target_refs') or []),
            written_fields=list(rec.get('written_fields') or []),
            allowed_fields=allowed,
            last_proposer=rec.get('last_proposer'),
            needs_llm_fallback=(status in (SegmentStatus.UNRESOLVED, SegmentStatus.AMBIGUOUS)),
            llm_patch_allowed=bool(rec.get('llm_patch_allowed', status != SegmentStatus.HARD_GATED)),
            is_quote_line=is_q_line,
        ))

    quote_lines = list(msg_meta.get('quote_lines') or [])
    deal_lines = list(msg_meta.get('deal_lines') or [])

    if not segments:
        raw_txt = str(message.get('raw_text') or '')
        # 资讯、附件、撤回包装在分段前已经被工作流过滤。沿用该轮原因，不重新阅读正文。
        ignored = (res.get('message_analysis') or {}).get('ignored_reason')
        msg_gate = ignored or msg_meta.get('gate_reason')
        if msg_gate:
            segments.append(SegmentReport(
                segment_id='s1',
                text=raw_txt,
                span=(0, len(raw_txt)),
                status=SegmentStatus.HARD_GATED,
                speech_act=(SpeechAct.CANCEL_INTENT if not ignored and (
                    'WITHDRAW' in str(msg_gate) or 'CANCEL' in str(msg_gate)) else SpeechAct.HOLD_CHAT),
                gate_reason=str(msg_gate),
                consumed=[],
                residual_masked='',
                candidates=_live_candidates_from_state(state),
                allowed_fields=allowed,
                needs_llm_fallback=False,
                llm_patch_allowed=False,
            ))
        elif quote_lines or deal_lines or res.get('quote_results') or res.get('deal_results'):
            # 纯格式化行情或正式成交单：所有数字均已由规则消费并遮罩，整体 RESOLVED 走快路径
            consumed_q: list[ConsumedToken] = []
            for m_num in re.finditer(r'\d+(?:\.\d+)?(?:\.(?:IB|SH|SZ|BJ))?', raw_txt, re.I):
                tok_s = m_num.group(0)
                k_t = 'bond_code' if re.search(r'\.(?:IB|SH|SZ|BJ)$|^\d{6,9}$', tok_s, re.I) else 'num'
                consumed_q.append(ConsumedToken(start=m_num.start(), end=m_num.end(), kind=k_t, value=tok_s))
            res_masked, m_toks = mask_residual_with_tokens(raw_txt, consumed_q)
            segments.append(SegmentReport(
                segment_id='s1',
                text=raw_txt,
                span=(0, len(raw_txt)),
                status=SegmentStatus.RESOLVED,
                speech_act=SpeechAct.QUOTE_PROPOSE,
                gate_reason=None,
                consumed=consumed_q,
                residual_masked=res_masked,
                masked_tokens=m_toks,
                candidates=_live_candidates_from_state(state),
                allowed_fields=allowed,
                needs_llm_fallback=False,
                llm_patch_allowed=False,
                is_quote_line=bool(quote_lines or res.get('quote_results')),
            ))
        else:
            segments.append(SegmentReport(
                segment_id='s1',
                text=raw_txt,
                span=(0, len(raw_txt)),
                status=SegmentStatus.IGNORED if not raw_txt.strip() else SegmentStatus.HARD_GATED,
                speech_act=SpeechAct.HOLD_CHAT,
                gate_reason='EMPTY_OR_NOOP',
                residual_masked='',
                candidates=_live_candidates_from_state(state),
                allowed_fields=allowed,
                needs_llm_fallback=False,
                llm_patch_allowed=False,
            ))

    # 计算 quote_residual_lines：已切出的行情行永不送 F-C；仅当同条消息切出过行情且残留未解析的疑似漏切行情行时才填充。
    # 只送规则层未消费的行：片段没有关联任何实体（未切出行情、未被询价/成交/补充消费）、未写入任何字段，
    # 且「未被规则消费的残余文本」里仍有券标识与数字；与成交单行、已切出行情行重合的行一律不送。
    quote_residual_lines: list[dict[str, Any]] = []
    parsed_quote_texts = [
        str(q.get('text') or '').strip()
        for q in quote_lines
        if isinstance(q, dict) and str(q.get('status') or '').upper() == 'PARSED' and str(q.get('text') or '').strip()
    ]
    deal_texts = [str(d.get('evidence_text') or '').strip() for d in deal_lines if isinstance(d, dict) and str(d.get('evidence_text') or '').strip()]

    def _seg_consumed(seg: SegmentReport) -> bool:
        if seg.target_refs or seg.written_fields:
            return True
        st = seg.text.strip()
        if not st:
            return True
        for t in (*parsed_quote_texts, *deal_texts):
            if st in t or t in st:
                return True
        return False

    if (quote_lines or res.get('quote_results')) and any(s.status in (SegmentStatus.UNRESOLVED, SegmentStatus.AMBIGUOUS) for s in segments):
        raw_lines = str(message.get('raw_text') or '').splitlines()
        for seg in segments:
            if seg.status not in (SegmentStatus.UNRESOLVED, SegmentStatus.AMBIGUOUS):
                continue
            if _seg_consumed(seg):
                continue
            probe = seg.residual_masked if seg.consumed else seg.text
            probe = re.sub(r'\{[A-Z_]+\d*\}', ' ', probe or '')
            if re.search(r'(?:\d{6,9}|2[0-6][\u4e00-\u9fff]{2,})', probe) and re.search(r'[一二三四五六七八九十百千万亿]|\d+\.\d+', probe):
                ln_no = 1
                for r_idx, r_ln in enumerate(raw_lines, 1):
                    if seg.text.strip() and seg.text.strip() in r_ln:
                        ln_no = r_idx
                        break
                quote_residual_lines.append({'line_no': ln_no, 'text': seg.text})

    has_image = bool(
        message.get('image_bytes')
        or message.get('image_url')
        or message.get('upload_file_id')
        or (isinstance(message.get('attachments'), list) and any(
            isinstance(a, dict) and str(a.get('type') or a.get('media_type') or '').startswith('image')
            for a in message['attachments']
        ))
    )

    has_open_segment = any(s.status in (SegmentStatus.UNRESOLVED, SegmentStatus.AMBIGUOUS) for s in segments)
    fast_path = (not has_open_segment) and (not quote_residual_lines) and (not has_image)

    return ParseReport(
        message_id=mid,
        speaker=speaker,
        direction=direction,
        fast_path=fast_path,
        segments=segments,
        quote_residual_lines=quote_residual_lines,
        has_image=has_image,
        security_blocked=sec_blocked,
        hint_results=hint_recs,
    )
