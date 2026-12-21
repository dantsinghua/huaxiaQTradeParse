"""确定性现券规则引擎封装（RuleEngine / RuleOutcome / RuleHints）。"""
from __future__ import annotations

import copy
import dataclasses
import json
from typing import Any

from huaxia.workflow_wire import loads_workflow_object

from huaxia.spot_bond_context import (
    RULE_HINTS,
    SEGMENT_SINK,
    load_spot_state,
    process_spot_message,
)
from huaxia.spot_bond_workflow import (
    _apply_spot_canonical_enrichment,
    _enrich_with_master_data,
    _image_issue_output,
    _is_image_message,
    _security_spot_output,
    _spot_engine,
    _spot_output_pack,
    _spot_security_scan,
    _strip_image_placeholders,
)

from .report import build_parse_report


@dataclasses.dataclass
class RuleHints:
    """经 G1–G8 裁决通过的 F-B 言语行为提示与 F-C 补抽行情行，用于触发规则内核确定性重跑。"""
    message_id: str | None = None
    speech_acts: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    extra_quote_lines: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    new_inquiries: list[dict[str, Any]] = dataclasses.field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            'speech_acts': copy.deepcopy(self.speech_acts),
            'extra_quote_lines': copy.deepcopy(self.extra_quote_lines),
            'new_inquiries': copy.deepcopy(self.new_inquiries),
        }
        if self.message_id is not None:
            out['message_id'] = self.message_id
        return out


@dataclasses.dataclass
class RuleOutcome:
    result: dict[str, Any]
    state_before: dict[str, Any]
    state_after: dict[str, Any]
    fast_path: bool = True
    segment_records: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    hint_results: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    # 本次解析的完整消息与历史（merge 带提示重跑时原样使用，避免只用片段文本重跑丢掉成交单等非片段内容）
    message: dict[str, Any] | None = None
    history: list[dict[str, Any]] | None = None


class RuleEngine:
    """无状态现券规则引擎封装：输出结构与离线 DifyDslNodeExecutor 完全同构。"""

    def run(
        self,
        message: dict[str, Any],
        state: dict[str, Any] | None = None,
        history: list[dict[str, Any]] | None = None,
        *,
        hints: RuleHints | dict[str, Any] | None = None,
        master_data_json: str = '[]',
    ) -> RuleOutcome:
        msg = copy.deepcopy(message)
        pre_state = load_spot_state(state, msg)
        hist = list(history or [])[-16:]

        sec = _spot_security_scan({'message': msg, 'history': hist})
        if sec.get('verdict') == 'block':
            sec_pack = _security_spot_output(msg, pre_state, sec)
            res = loads_workflow_object(sec_pack['result_json'], 'result')
            st_after = loads_workflow_object(sec_pack['state_json'], 'state')
            res['state'] = st_after
            return RuleOutcome(
                result=res,
                state_before=pre_state,
                state_after=st_after,
                fast_path=True,
                segment_records=[],
                hint_results=[],
            )

        mid_str = str(msg.get('message_id') or '')
        raw_txt = str(msg.get('raw_text') or '')
        has_real_image = bool(
            msg.get('images_present')
            or msg.get('image_bytes')
            or msg.get('image_url')
            or msg.get('upload_file_id')
            or (isinstance(msg.get('attachments'), list) and msg.get('attachments'))
        )
        explicit_img_envelope = (msg.get('content_type') in ('image', 'mixed')) or ('images_present' in msg)
        if _is_image_message(msg) and explicit_img_envelope and not has_real_image and mid_str not in (pre_state.get('seen_message_ids') or []):
            raw_vision = msg.get('vision') if msg.get('vision') is not None else msg.get('vision_policy')
            vision_opt = str(raw_vision or 'off').strip().lower()
            if not _strip_image_placeholders(raw_txt):
                code = 'IMAGE_SKIPPED' if vision_opt == 'off' and raw_vision is not None else 'IMAGE_ORIGINAL_MISSING'
                desc = (
                    '视觉识别已关闭（vision=off），图片未进入 OCR，需人工查看原图'
                    if code == 'IMAGE_SKIPPED'
                    else '图片原件缺失（IMAGE_ORIGINAL_MISSING），需补传原图或人工核对'
                )
                img_out = _image_issue_output(_spot_engine(), msg, copy.deepcopy(pre_state), code, desc)
                img_out = _enrich_with_master_data(img_out, master_data_json)
                packed = _spot_output_pack(img_out)
                res = loads_workflow_object(packed['result_json'], 'result')
                st_after = loads_workflow_object(packed['state_json'], 'state')
                res['state'] = st_after
                return RuleOutcome(
                    result=res,
                    state_before=pre_state,
                    state_after=st_after,
                    fast_path=True,
                    segment_records=[],
                    hint_results=[],
                )

        sink_records: list[dict[str, Any]] = []

        hints_dict: dict[str, Any] | None = None
        if isinstance(hints, RuleHints):
            hints_dict = hints.to_dict()
        elif isinstance(hints, dict):
            hints_dict = copy.deepcopy(hints)
        if hints_dict is not None and not hints_dict.get('message_id'):
            hints_dict['message_id'] = mid_str

        tok_sink = SEGMENT_SINK.set(sink_records)
        tok_hints = RULE_HINTS.set(hints_dict)
        try:
            raw_out = process_spot_message(msg, copy.deepcopy(pre_state), hints=hints_dict, segment_sink=sink_records)
        finally:
            RULE_HINTS.reset(tok_hints)
            SEGMENT_SINK.reset(tok_sink)

        if (raw_out.get('message_analysis') or {}).get('ignored_reason'):
            # 与工作流短路出口一致。已忽略的消息不能把历史询价再次投影成新业务字段。
            enriched = raw_out
        else:
            enriched = _enrich_with_master_data(raw_out, master_data_json)
            enriched = _apply_spot_canonical_enrichment(enriched, msg)
        packed = _spot_output_pack(enriched)
        res = loads_workflow_object(packed['result_json'], 'result')
        if 'entity_lookup_requests' not in res and packed.get('entity_lookup_requests_json'):
            try:
                parsed_reqs = json.loads(packed['entity_lookup_requests_json'])
                if isinstance(parsed_reqs, list):
                    res['entity_lookup_requests'] = parsed_reqs
            except (TypeError, ValueError):
                pass
        if 'deal_results' not in res and packed.get('deal_results_json'):
            try:
                parsed_deals = json.loads(packed['deal_results_json'])
                if isinstance(parsed_deals, list):
                    res['deal_results'] = parsed_deals
            except (TypeError, ValueError):
                pass
        st_after = loads_workflow_object(packed['state_json'], 'state')
        res['state'] = st_after

        hint_results = [r for r in sink_records if isinstance(r, dict) and r.get('kind') == 'hint_result']
        temp_outcome = RuleOutcome(
            result=res,
            state_before=pre_state,
            state_after=st_after,
            fast_path=True,
            segment_records=sink_records,
            hint_results=hint_results,
            message=copy.deepcopy(message),
            history=copy.deepcopy(list(history or [])),
        )
        rep = build_parse_report(msg, temp_outcome)
        temp_outcome.fast_path = rep.fast_path
        return temp_outcome
