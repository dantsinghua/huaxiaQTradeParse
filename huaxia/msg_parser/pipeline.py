"""现券解析主流水线（SpotPipeline / parse_spot_payload）。"""
from __future__ import annotations

import copy
import hashlib
import random
import threading
import time
from typing import Any

from ..ocr_normalize import ocr_normalization_trace
from . import RULE_VERSION
from .config import ParserConfig
from .contracts import ParseRequest, ParseResponse, ParserTrace, parse_request
from .errors import MsgParserError
from .llm.executor import Deadline, FlowCall, FlowExecutor, FlowResult
from .llm.flows import build_fa_call, build_fb_call, build_fc_call
from .merge import MergeArbiter
from .policy import LlmPolicy, PolicyStore
from .review import HttpCallbackSink, ReviewQueue
from .rules.engine import RuleEngine
from .rules.report import SegmentStatus, SpeechAct, build_parse_report


class SpotPipeline:
    """无状态现券解析流水线：
    1. 确定性规则引擎先行，若 `fast_path=True` 直接返回（零大模型延迟）；
    2. `fast_path=False` 时按策略档位（off/shadow/assist）并发调用 F-A / F-B / F-C / F-E；
    3. 经 G1–G8 合并门禁裁决，任何冲突产出 `review_flags` / `risk_flags`，绝不污染规则只读字段；
    4. F-D 只读复核在后台有界队列异步执行，永不阻塞主链路或回改业务结果。
    """

    def __init__(
        self,
        config: ParserConfig | None = None,
        *,
        executor: FlowExecutor | None = None,
        rule_engine: RuleEngine | None = None,
        policy_store: PolicyStore | None = None,
        review_queue: ReviewQueue | None = None,
        driver_mode: str = 'embedded',
    ) -> None:
        self.config = config or ParserConfig.from_env()
        self.rule_engine = rule_engine or RuleEngine()
        self.executor = executor or FlowExecutor(self.config)
        self.policy_store = policy_store or PolicyStore(
            self.config.initial_policy,
            persist_path=self.config.policy_file or None,
            kill_switch=self.config.kill_switch,
        )
        self.arbiter = MergeArbiter(min_confidence=self.config.min_confidence, rule_engine=self.rule_engine)
        if review_queue is not None:
            self.review_queue: ReviewQueue | None = review_queue
        elif self.config.review_callback_url:
            sink = HttpCallbackSink(self.config.review_callback_url, self.config.review_callback_secret)
            self.review_queue = ReviewQueue(self.executor, sink)
        else:
            self.review_queue = ReviewQueue(self.executor, None)
        self.driver_mode = driver_mode
        self._inflight_sem = threading.Semaphore(max(1, int(self.config.max_inflight)))

    def _effective_policy(self, req: ParseRequest) -> LlmPolicy:
        configured: set[str] = set()
        for fid, cat in (('F-A', 'residual_slots'), ('F-B', 'speech_act'), ('F-C', 'quote_residual'), ('F-D', 'review'), ('F-E', 'vision')):
            if self.executor.get_client(fid) is not None:
                fcfg = self.config.flows.get(fid)
                if fcfg is None or fcfg.api_key:
                    configured.add(cat)
        srv_pol = self.policy_store.snapshot().mask_unconfigured(configured, kill_switch=self.config.kill_switch)
        return srv_pol.apply_request_override(req.options.llm_policy)

    def _build_exec_tag(self, driver: str, policy: LlmPolicy, *, security_blocked: bool, any_applied: bool, fast_path: bool) -> str:
        if security_blocked:
            mode_lbl = 'security'
        else:
            vals = set(policy.to_dict().values())
            if vals == {'off'} or fast_path:
                mode_lbl = 'rules' if vals == {'off'} else ('assist-noop' if 'assist' in vals else ('shadow' if 'shadow' in vals else 'rules'))
            elif 'assist' in vals:
                mode_lbl = 'assist' if any_applied else 'assist-noop'
            elif 'shadow' in vals:
                mode_lbl = 'shadow'
            else:
                mode_lbl = 'rules'
        return f'msg-parser:{driver}:{mode_lbl}@{RULE_VERSION}'

    def _try_run_vision(
        self,
        req: ParseRequest,
        policy: LlmPolicy,
        deadline: Deadline,
        llm_calls: list[dict[str, Any]],
        fallbacks: list[str],
        image_paths: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        msg = copy.deepcopy(req.message)
        if policy.mode('vision') != 'assist' or msg.get('vision') == 'off':
            return msg
        client = self.executor.get_client('F-E')
        if client is None:
            return msg

        upload_id = msg.get('upload_file_id')
        img_url = msg.get('image_url')
        img_bytes = msg.get('image_bytes')
        if not (image_paths or upload_id or img_url or img_bytes):
            for att in msg.get('attachments') or []:
                if isinstance(att, dict) and str(att.get('type') or att.get('media_type') or '').startswith('image'):
                    upload_id = att.get('upload_file_id') or upload_id
                    img_url = att.get('url') or img_url
                    img_bytes = att.get('bytes') or img_bytes
                    break
        if not (image_paths or upload_id or img_url or img_bytes):
            return msg

        try:
            files = []
            if not image_paths and not upload_id and isinstance(img_bytes, (bytes, bytearray)):
                image_paths = [{'bytes': bytes(img_bytes)}]
            if image_paths:
                for image in image_paths:
                    raw = image['bytes']
                    mime = str(image.get('mime') or image.get('mime_type') or '').strip()
                    if not mime:
                        if raw[:3] == b'\xff\xd8\xff':
                            mime = 'image/jpeg'
                        elif raw[:4] == b'RIFF' and raw[8:12] == b'WEBP':
                            mime = 'image/webp'
                        else:
                            mime = 'image/png'
                    up = client.upload_image(raw, hashlib.sha256(raw).hexdigest(), mime_type=mime)
                    if not up.get('id'):
                        raise ValueError('IMAGE_UPLOAD_FAILED')
                    files.append({'type': 'image', 'transfer_method': 'local_file', 'upload_file_id': up['id']})
            elif upload_id:
                files.append({'type': 'image', 'transfer_method': 'local_file', 'upload_file_id': upload_id})
            else:
                files.append({'type': 'image', 'transfer_method': 'remote_url', 'url': img_url})
            fe_inputs: dict[str, Any] = {'payload': '{"hint": null}'}
            if files:
                # 同步按 fe_vision.yml 的 start.image (type=file) 传参，同时保留顶层 files 兼容历史 mock
                fe_inputs['image'] = files[0]
            fe_call = FlowCall(
                flow='F-E',
                segment_id='vision',
                inputs=fe_inputs,
                files=files,
            )
            fe_res = self.executor.run_one(fe_call, deadline)
            llm_calls.append(fe_res.to_call_record_dict())
            if fe_res.status == 'ok' and isinstance(fe_res.output, dict):
                tr = str(fe_res.output.get('transcription') or '').strip()
                if tr:
                    # OCR 转录同义词归一化（0fr→ofr、6id→bid …）：只作用于转录文本，聊天原文不动；前后文本与替换明细留痕
                    ocr_trace = ocr_normalization_trace(tr)
                    tr = ocr_trace['ocr_text_normalized']
                    msg.update(ocr_trace)
                    msg['source_raw_text'] = msg.get('raw_text', '')
                    msg['raw_text'] = (str(msg.get('raw_text') or '') + '\n' + tr).strip()
                    msg['transcription'] = tr
                    msg['ocr_status'] = 'ok'
            else:
                fallbacks.append(f'F-E:{fe_res.status}')
        except Exception as exc:  # noqa: BLE001
            fallbacks.append(f'F-E:{type(exc).__name__}')
        return msg

    def parse(
        self, req_or_payload: ParseRequest | dict[str, Any], *, driver_override: str | None = None,
        image_paths: list[dict[str, Any]] | None = None,
    ) -> ParseResponse:
        req = parse_request(req_or_payload)
        if not self._inflight_sem.acquire(blocking=False):
            raise MsgParserError('PARSER_BUSY', 'msg_parser inflight limit reached', status=429)

        t_start = time.perf_counter()
        try:
            driver = driver_override or self.driver_mode
            budget_ms = int(req.options.deadline_ms or self.config.deadline_ms)
            deadline = Deadline(budget_ms)
            policy = self._effective_policy(req)

            llm_calls: list[dict[str, Any]] = []
            fallbacks: list[str] = []

            t_rule0 = time.perf_counter()
            eff_msg = self._try_run_vision(req, policy, deadline, llm_calls, fallbacks, image_paths)
            outcome = self.rule_engine.run(eff_msg, req.state, req.history)
            report = build_parse_report(eff_msg, outcome)
            rule_ms = (time.perf_counter() - t_rule0) * 1000.0

            decisions_dicts: list[dict[str, Any]] = []
            hints_applied: list[dict[str, Any]] = []
            sync_flags_dicts: list[dict[str, Any]] = []
            shadow_result: dict[str, Any] | None = None
            applied_fields: set[str] = set()
            final_result = copy.deepcopy(outcome.result)
            final_state = copy.deepcopy(outcome.state_after)
            final_result['state'] = final_state

            llm_ms = 0.0
            merge_ms = 0.0

            if not report.fast_path and not report.security_blocked:
                calls_to_run: list[FlowCall] = []
                for seg in report.segments:
                    if seg.status not in (SegmentStatus.UNRESOLVED, SegmentStatus.AMBIGUOUS):
                        continue
                    # F-A 残余槽位抽取
                    if policy.mode('residual_slots') in ('shadow', 'assist'):
                        calls_to_run.append(build_fa_call(seg, report, eff_msg, req.history))
                    else:
                        llm_calls.append(FlowResult(flow='F-A', segment_id=seg.segment_id, status='skipped_policy').to_call_record_dict())

                    # F-B 言语行为判定（仅当片段 speech_act 为 UNKNOWN_ACT 或无活跃候选需新建高风险询价时调用）
                    act_val = str(getattr(seg.speech_act, 'value', seg.speech_act))
                    need_fb = (act_val == SpeechAct.UNKNOWN_ACT.value) or (not seg.candidates)
                    if need_fb:
                        if policy.mode('speech_act') in ('shadow', 'assist'):
                            calls_to_run.append(build_fb_call(seg, report, eff_msg, req.history))
                        else:
                            llm_calls.append(FlowResult(flow='F-B', segment_id=seg.segment_id, status='skipped_policy').to_call_record_dict())

                if report.quote_residual_lines:
                    if policy.mode('quote_residual') in ('shadow', 'assist'):
                        calls_to_run.append(build_fc_call(report, eff_msg))
                    else:
                        llm_calls.append(FlowResult(flow='F-C', segment_id='quote_residual', status='skipped_policy').to_call_record_dict())

                if calls_to_run:
                    t_llm0 = time.perf_counter()
                    flow_results = self.executor.run_many(calls_to_run, deadline)
                    llm_ms = (time.perf_counter() - t_llm0) * 1000.0
                    for fr in flow_results:
                        llm_calls.append(fr.to_call_record_dict())
                        if fr.status != 'ok':
                            fallbacks.append(f'{fr.flow}:{fr.segment_id}:{fr.status}')

                    ok_results = [fr for fr in flow_results if fr.status == 'ok']
                    if ok_results:
                        t_mrg0 = time.perf_counter()
                        want_shadow = (req.options.trace_level == 'full')
                        m_out = self.arbiter.arbitrate(outcome, report, ok_results, policy, compute_shadow=want_shadow)
                        merge_ms = (time.perf_counter() - t_mrg0) * 1000.0
                        final_result = m_out.result
                        final_state = m_out.state
                        final_result['state'] = final_state
                        decisions_dicts = [d.to_dict() for d in m_out.decisions]
                        hints_applied = list(m_out.hints_applied)
                        sync_flags_dicts = [f.to_dict() for f in m_out.review_flags]
                        applied_fields = set(m_out.applied_fields)
                        shadow_result = m_out.shadow_result

            any_applied = any(d.get('applied') for d in decisions_dicts) or bool(hints_applied)

            # F-D 只读异步复核触发判定（永不阻塞、永不改 final_result）
            review_pending = False
            rev_mode = policy.mode('review')
            if rev_mode in ('shadow', 'assist') and req.options.review != 'skip' and not report.security_blocked and self.review_queue is not None:
                should_review = (
                    req.options.review == 'force'
                    or any_applied
                    or bool(sync_flags_dicts)
                    or (self.config.review_sample_rate > 0 and random.random() < self.config.review_sample_rate)
                )
                if should_review:
                    tids = list((final_result.get('message_analysis') or {}).get('target_inquiry_ids') or [])
                    focus_ref = tids[0] if tids else final_state.get('focus_inquiry_id')
                    review_pending = self.review_queue.submit({
                        'context': {
                            'domain': 'spot_bond',
                            'conversation_id': str(eff_msg.get('conversation_id') or ''),
                            'session_id': str(eff_msg.get('conversation_id') or ''),
                            'session_epoch': req.options.session_epoch,
                            'message_id': str(eff_msg.get('message_id') or ''),
                            'request_id': req.request_id,
                        },
                        'message': copy.deepcopy(eff_msg),
                        'state_before': copy.deepcopy(outcome.state_before),
                        'result_after': copy.deepcopy(final_result),
                        'history': copy.deepcopy(req.history),
                        'applied_patch_fields': set(applied_fields),
                        'focus_target_ref': focus_ref,
                        'sync_flags': [],
                    })

            total_ms = (time.perf_counter() - t_start) * 1000.0
            seg_dicts = [s.to_dict() for s in report.segments]
            if req.options.trace_level != 'full':
                for sd in seg_dicts:
                    sd.pop('candidates', None)

            trace = ParserTrace(
                rule_version=RULE_VERSION,
                driver=driver,
                fast_path=report.fast_path,
                policy=policy.to_dict(),
                segments=seg_dicts,
                quote_residual_lines=list(report.quote_residual_lines),
                llm_calls=llm_calls,
                decisions=decisions_dicts,
                hints_applied=hints_applied,
                fallbacks=fallbacks,
                risk_flags=list(sync_flags_dicts),
                timings_ms={
                    'rule': round(rule_ms, 3),
                    'llm': round(llm_ms, 3),
                    'merge': round(merge_ms, 3),
                    'total': round(total_ms, 3),
                },
                truncated=False,
                shadow_result=shadow_result if req.options.trace_level == 'full' else None,
            )

            exec_tag = self._build_exec_tag(
                driver,
                policy,
                security_blocked=report.security_blocked,
                any_applied=any_applied,
                fast_path=report.fast_path,
            )
            res_without_dup = copy.deepcopy(final_result)
            res_without_dup['state'] = copy.deepcopy(final_state)

            return ParseResponse(
                request_id=req.request_id,
                result=res_without_dup,
                state=copy.deepcopy(final_state),
                execution_engine=exec_tag,
                parser_trace=trace,
                review_flags=sync_flags_dicts,
                review_pending=review_pending,
            )
        finally:
            self._inflight_sem.release()

    def close(self) -> None:
        if self.review_queue is not None:
            self.review_queue.close()


def parse_spot_payload(
    payload: dict[str, Any] | ParseRequest,
    *,
    pipeline: SpotPipeline | None = None,
    driver_override: str | None = None,
) -> ParseResponse:
    pipe = pipeline or SpotPipeline()
    return pipe.parse(payload, driver_override=driver_override)
