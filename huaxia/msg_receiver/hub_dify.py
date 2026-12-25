"""SessionEngineHub 回放引擎构建、工作流执行路由与 Dify 瘦身线协议恢复。"""

from __future__ import annotations

import copy
import http.client
import json
import os
import re
import ssl
import urllib.error

from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.context_client import (
    DIFY_QUOTA_EXHAUSTED,
    DifyOutputDecodeError,
    is_dify_quota_exhausted,
    workflow_used_model,
)
from huaxia.context_engine import _scope_date, validate_deal_condition_rule
from huaxia.conversation_storage import money_write_day
from huaxia.integrations import SourceAuthRegistry
from huaxia.msg_receiver._facade import facade_attr
from huaxia.msg_receiver.common import public_routes_only
from huaxia.msg_receiver.dsl_runtime import LiveDify118Client
from huaxia.parser_images import available_images
from huaxia.parser_router import ParserMasterRouter
from huaxia.tester_replay import validate_tester_result
from huaxia.workflow_candidates import effective_ocr_message, workflow_candidates


class SessionHubDifyMixin:
    """回放隔离引擎、现券/资金执行驱动选择及 Dify 状态瘦身/防僵尸恢复。"""

    _extract_available_images = staticmethod(available_images)
    _effective_ocr_message = staticmethod(effective_ocr_message)

    def release_replay_session(self, domain: str, session_id: str) -> None:
        if self.replay_scope is None:
            return
        with self._registry_lock:
            key = (domain, session_id)
            session = self._sessions.get(key)
            if session is not None and not session.get('active_refs'):
                del self._sessions[key]

    def new_replay_engine(self):
        if not self.tester_sandbox and facade_attr('public_routes_only', public_routes_only)():
            raise RuntimeError('PRIVATE_TESTER_REQUIRED')
        # 每批持有独立会话和状态。共享只读实体服务、当前工作流与本方身份，不建业务库、后台线程或下游。
        return facade_attr('SessionEngineHub', type(self))(
            tester_sandbox=True, workflow_source=self, es_service=self.es_service,
            max_sessions=50_000, max_turns_per_session=8, media_store=self.media_store,
            source_auth=SourceAuthRegistry(), parser_router=ParserMasterRouter(),
            kafka_bootstrap_servers='', spot_engine_driver='auto', repo_engine_driver='auto',
            logger=self.logger, llm_enabled=True,
            start_background_workers=False, replay_mode=True,
        )

    def _workflow_inputs(self, domain, client, message, history):
        if not isinstance(client, facade_attr('LiveDify118Client', LiveDify118Client)):
            return {}
        with self.borrow_business_es() as biz_es:
            master = workflow_candidates(biz_es, domain, message, history)
        return {'master_data': master} if master else {}

    def _backfill_legacy_dify_output(
        self,
        domain: str,
        message: dict,
        prev_state: dict | None,
        parsed: dict,
        proof: dict,
    ) -> None:
        """兼容行内尚未更新工作流的既有 Dify 1.18 应用（如 R2）：仅当远端响应缺省 business_rows 时在宿主侧补投影，
        若远端已返回 business_rows（含畸形值）则原样交由 validate_tester_result 严格校验。"""
        if not isinstance(parsed, dict) or 'business_rows' in parsed:
            return
        state_obj = parsed.get('state')
        blocked = parsed.get('processing_status') == 'security_blocked'
        if domain == 'spot_bond':
            if isinstance(state_obj, dict):
                state_obj.setdefault('deals', [])
            if blocked:
                parsed['business_rows'] = []
            else:
                from huaxia.bond_parser.business_view import build_bond_business_rows

                parsed['business_rows'] = build_bond_business_rows(
                    parsed,
                    message=message,
                    review_flags=parsed.get('issues') or [],
                )
            return
        if domain == 'money_market':
            if blocked:
                parsed['business_rows'] = []
                parsed.setdefault('money_rows', [])
                parsed.setdefault('money_row_links', [])
                return
            eff_msg = self._effective_ocr_message(message, parsed)
            if isinstance(state_obj, dict):
                if not parsed.get('deals_synced') and 'deals' not in state_obj:
                    from huaxia.repo_parser.rules import sync_repo_deals

                    day = money_write_day(message, prev_state, state_obj)
                    previous = prev_state or {}
                    if day != _scope_date(message):
                        previous = previous.get('_reference_state') or {}
                    sync_repo_deals(
                        state_obj,
                        parsed,
                        eff_msg,
                        prev_deals=copy.deepcopy(previous.get('deals') or []),
                        prev_deal_seq=int(previous.get('deal_seq') or 0),
                        deal_condition_rule=self._money_deal_rule(eff_msg),
                    )
                state_obj.setdefault('deals', [])
            if 'money_rows' not in parsed or 'money_row_links' not in parsed:
                from huaxia.repo_parser.money_rows import project_money_workflow_rows

                project_money_workflow_rows(
                    eff_msg,
                    parsed,
                    es_resolved=parsed.get('es_entity_recognitions') or {},
                    fast_path=not workflow_used_model(parsed, proof),
                )
            parsed.setdefault('business_rows', [])

    def _record_workflow_path(self, domain: str, message: dict, parsed: dict, proof: dict) -> None:
        if self.replay_scope is not None:
            self.replay_scope.accept(proof)
        if self.require_tester_dify or self.replay_scope is not None:
            try:
                validate_tester_result(domain, message, parsed, proof)
            except RuntimeError as exc:
                exc.workflow_id = proof.get('workflow_id')
                exc.run_id = proof.get('workflow_run_id')
                raise
        fast = not workflow_used_model(parsed, proof)
        self._tls.last_parser_meta = {
            'fast_path': fast,
            'business_rows': parsed.get('business_rows'),
            'review_flags': parsed.get('review_flags') or [],
            'authoritative': self.require_tester_dify or bool(proof.get('workflow_id')) or 'business_rows' in parsed,
            'parser_trace': {
                'driver': 'dify-http', 'fast_path': fast, 'total_tokens': proof.get('total_tokens'),
                'workflow_run_id': proof.get('workflow_run_id'), 'workflow_id': proof.get('workflow_id'),
                'workflow_attempts': [
                    {k: entry.get(k) for k in ('attempt', 'status', 'workflow_run_id') if k in entry}
                    for entry in proof.get('attempts') or [] if isinstance(entry, dict)
                ],
            },
        }

    @staticmethod
    def _is_non_fallback_dify_error(exc: BaseException) -> bool:
        """协议损坏、身份失配、配额耗尽或测试台强约束错误严禁静默降级到本地规则。"""
        if isinstance(exc, DifyOutputDecodeError) or is_dify_quota_exhausted(exc):
            return True
        msg = str(exc).strip()
        if msg == DIFY_QUOTA_EXHAUSTED:
            return True
        return any(code in msg for code in ('WORKFLOW_IDENTITY_MISMATCH', 'TESTER_DIFY_REQUIRED'))

    def _run_spot_engine(
        self,
        message: dict,
        prev_state: dict | None,
        history: list[dict],
        *,
        image_paths: list[dict] | None = None,
        verified_files: list[dict] | None = None,
        llm_enabled_override: bool | None = None,
    ) -> tuple[dict, str]:
        src = self.workflow_source or self
        with src._config_lock:
            spot_mode = src._workflow_cfg['spot_bond']['mode']
            if spot_mode == 'dify' and llm_enabled_override is False:
                raise ValueError('DIFY_MODE_LLM_DISABLE_FORBIDDEN')
            eff_llm = src.llm_enabled if llm_enabled_override is None else (src.llm_enabled and bool(llm_enabled_override))
            client = src._dify_clients.get('spot_bond') if eff_llm else None
            if self.replay_scope is not None:
                self.replay_scope.check_config(src, 'spot_bond')
            if self.require_tester_dify and client is None:
                raise RuntimeError('TESTER_DIFY_REQUIRED')
            if spot_mode == 'dify' and src.llm_enabled and client is None:
                raise RuntimeError('DIFY_MODE_CLIENT_UNAVAILABLE')
            dsl_exec = src._dsl_executors['spot_bond']
            spot_drv = self.spot_engine_driver
            sp_driver = self.spot_parser_driver
        self._last_dispatched_files = list(verified_files or [])
        self._tls.last_parser_meta = None

        use_bond_parser = spot_drv in ('msg_parser', 'bond_parser') or (
            spot_drv == 'auto' and not self.tester_sandbox
            and bool((os.environ.get('BOND_PARSER_URL') or os.environ.get('BOND_PARSER_DRIVER') or '').strip())
        )
        if use_bond_parser:
            if sp_driver is None:
                from huaxia.bond_parser import build_bond_parser_driver
                sp_driver = build_bond_parser_driver(fuzzy_service=self.business_es_service)
                self.spot_parser_driver = sp_driver
            opts = {'_reference_prepared': True} if eff_llm else {
                '_reference_prepared': True,
                'llm_enabled': False,
                'llm_policy': {k: 'off' for k in ('residual_slots', 'speech_act', 'quote_residual', 'vision', 'review')},
            }
            image_args = {'image_paths': image_paths} if eff_llm and image_paths else {}
            mp_resp = sp_driver.parse(dict(message), prev_state or {}, history[-16:], options=opts, **image_args)
            raw_pt = getattr(mp_resp, 'parser_trace', None)
            trace = raw_pt.to_dict() if hasattr(raw_pt, 'to_dict') else dict(raw_pt or {})
            flags = [f if isinstance(f, dict) else f.to_dict() for f in (mp_resp.review_flags or [])]
            rev_status = 'pending' if getattr(mp_resp, 'review_pending', False) else ('flagged' if flags else '')
            if hasattr(mp_resp, 'engine_out') and isinstance(mp_resp.engine_out, dict):
                engine_out = dict(mp_resp.engine_out)
                exec_tag = str(getattr(mp_resp, 'exec_tag', '') or f"msg-parser:{trace.get('driver', 'embedded')}:{trace.get('rule_version', 'spot-rules-2.0')}")
            else:
                engine_out = dict(mp_resp.result)
                engine_out['state'] = mp_resp.state
                drv_mode = str(trace.get('driver') or getattr(sp_driver, 'mode', 'embedded'))
                rule_ver = str(trace.get('rule_version') or 'spot-rules-2.0')
                exec_tag = str(getattr(mp_resp, 'exec_tag', '') or f'msg-parser:{drv_mode}:{rule_ver}')
            self._tls.last_parser_meta = {
                'service': 'bond_parser',
                'parser_trace': trace,
                'review_flags': flags,
                'review_status': rev_status,
                'fast_path': bool(trace.get('fast_path', True)),
                'business_rows': getattr(mp_resp, 'business_rows', None),
                'mq_messages': getattr(mp_resp, 'mq_messages', None),
                'es_resolved': getattr(mp_resp, 'es_resolved', None),
            }
            return engine_out, exec_tag

        if spot_drv != 'dsl' and client is not None:
            try:
                self.tester_jobs.phase('dify')
                dify_spot_state, dify_spot_hist, spot_pruned = self._prepare_dify_spot_wire(
                    message, prev_state or {}, history,
                )
                parsed, proof = client.parse(
                    message, dify_spot_state, dify_spot_hist, image_paths=image_paths,
                    **self._workflow_inputs('spot_bond', client, message, dify_spot_hist),
                )
                if spot_pruned and isinstance(parsed, dict) and isinstance(parsed.get('state'), dict):
                    self._merge_restored_spot_state(prev_state or {}, parsed['state'], spot_pruned)
                self.tester_jobs.phase('engine')
                if isinstance(client, facade_attr('LiveDify118Client', LiveDify118Client)):
                    self._backfill_legacy_dify_output('spot_bond', message, prev_state, parsed, proof)
                self._record_workflow_path('spot_bond', message, parsed, proof)
                return parsed, f"dify-http:{proof.get('workflow_run_id', '')}"
            except (urllib.error.URLError, http.client.HTTPException, ssl.SSLError, json.JSONDecodeError, TimeoutError, ConnectionError, RuntimeError) as exc:
                if (self._is_non_fallback_dify_error(exc)
                        or self.tester_sandbox or spot_mode == 'dify' or spot_drv == 'dify_legacy'):
                    raise
                self.logger.warning('[SPOT-FALLBACK] Dify HTTP failed (%s), falling back to deterministic DSL rules', exc)
        return dsl_exec.execute_spot_bond(message, prev_state, history)

    def _uses_repo_parser(self):
        return self.repo_engine_driver == 'repo_parser' or (
            self.repo_engine_driver == 'auto' and not self.tester_sandbox
            and bool((os.environ.get('REPO_PARSER_URL') or os.environ.get('REPO_PARSER_DRIVER') or '').strip())
        )

    def _run_money_engine(
        self,
        message: dict,
        prev_state: dict | None,
        history: list[dict],
        *,
        image_paths: list[dict] | None = None,
        verified_files: list[dict] | None = None,
        llm_enabled_override: bool | None = None,
    ) -> tuple[dict, str]:
        src = self.workflow_source or self
        with src._config_lock:
            money_mode = src._workflow_cfg['money_market']['mode']
            if money_mode == 'dify' and llm_enabled_override is False:
                raise ValueError('DIFY_MODE_LLM_DISABLE_FORBIDDEN')
            eff_llm = src.llm_enabled if llm_enabled_override is None else (src.llm_enabled and bool(llm_enabled_override))
            client = src._dify_clients.get('money_market') if eff_llm else None
            if self.replay_scope is not None:
                self.replay_scope.check_config(src, 'money_market')
            if self.require_tester_dify and client is None:
                raise RuntimeError('TESTER_DIFY_REQUIRED')
            if money_mode == 'dify' and src.llm_enabled and client is None:
                raise RuntimeError('DIFY_MODE_CLIENT_UNAVAILABLE')
            dsl_exec = src._dsl_executors['money_market']
            repo_drv = self.repo_engine_driver
            rp_driver = self.repo_parser_driver
        self._last_dispatched_files = list(verified_files or [])
        self._tls.last_parser_meta = None

        if self._uses_repo_parser():
            if rp_driver is None:
                from huaxia.repo_parser import build_repo_parser_driver
                rp_driver = build_repo_parser_driver(fuzzy_service=self.business_es_service)
                self.repo_parser_driver = rp_driver
            opts = {'llm_enabled': bool(eff_llm)}
            image_args = {'image_paths': image_paths} if eff_llm and image_paths else {}
            rp_resp = rp_driver.parse(message, prev_state or {}, history[-16:], options=opts, **image_args)
            raw_rpt = getattr(rp_resp, 'parser_trace', None)
            trace = raw_rpt.to_dict() if hasattr(raw_rpt, 'to_dict') else dict(raw_rpt or {})
            flags = [f if isinstance(f, dict) else f.to_dict() for f in (rp_resp.review_flags or [])]
            rev_status = 'flagged' if flags else ''
            engine_out = dict(rp_resp.result)
            engine_out['state'] = rp_resp.state
            drv_mode = str(trace.get('driver') or getattr(rp_driver, 'mode', 'embedded'))
            rule_ver = str(trace.get('rule_version') or 'repo-rules-2.0')
            exec_tag = str(getattr(rp_resp, 'exec_tag', '') or f'repo-parser:{drv_mode}:{rule_ver}')
            self._tls.last_parser_meta = {
                'service': 'repo_parser',
                'parser_trace': trace,
                'review_flags': flags,
                'review_status': rev_status,
                'fast_path': bool(trace.get('fast_path', True)),
                'business_rows': getattr(rp_resp, 'business_rows', None),
                'mq_messages': getattr(rp_resp, 'mq_messages', None),
                'es_resolved': getattr(rp_resp, 'es_resolved', None),
            }
            return engine_out, exec_tag

        dify_prev_state = (
            {k: v for k, v in prev_state.items() if k != '_repo_mq_ledger'}
            if isinstance(prev_state, dict)
            else {}
        )
        if repo_drv != 'dsl' and client is not None:
            try:
                self.tester_jobs.phase('dify')
                wire_state, wire_hist, money_pruned = self._prepare_dify_money_wire(
                    message, dify_prev_state, history,
                )
                parsed, proof = client.parse(
                    message, wire_state, wire_hist, image_paths=image_paths,
                    **self._workflow_inputs('money_market', client, message, wire_hist),
                )
                if (
                    money_pruned
                    and not dify_prev_state.get('_reference_state')
                    and isinstance(parsed, dict)
                    and isinstance(parsed.get('state'), dict)
                    and dify_prev_state.get('business_date') == parsed['state'].get('business_date')
                ):
                    self._merge_restored_money_state(dify_prev_state, parsed['state'], money_pruned)
                self.tester_jobs.phase('engine')
                if isinstance(client, facade_attr('LiveDify118Client', LiveDify118Client)):
                    self._backfill_legacy_dify_output('money_market', message, prev_state, parsed, proof)
                # 正式工作流已决定目标和成交状态。换版后不再用宿主里旧规则重新归约。
                self._record_workflow_path('money_market', message, parsed, proof)
                return parsed, f"dify-http:{proof.get('workflow_run_id', '')}"
            except (urllib.error.URLError, http.client.HTTPException, ssl.SSLError, json.JSONDecodeError, TimeoutError, ConnectionError, RuntimeError) as exc:
                if (self._is_non_fallback_dify_error(exc)
                        or self.tester_sandbox or money_mode == 'dify' or repo_drv == 'dify_legacy'):
                    raise
                self.logger.warning('[MONEY-FALLBACK] Dify HTTP failed (%s), falling back to deterministic DSL rules', exc)
        out_res, out_tag = dsl_exec.execute_money_market(message, prev_state, history)
        if (isinstance(out_res.get('state'), dict) and not out_res.get('deals_synced')
                and out_res.get('processing_status') != 'security_blocked'):
            from huaxia.repo_parser.rules import sync_repo_deals
            day = money_write_day(message, prev_state, out_res['state'])
            previous = prev_state or {}
            if day != _scope_date(message):
                previous = previous['_reference_state']
            eff_dsl_msg = self._effective_ocr_message(message, out_res)
            sync_repo_deals(out_res['state'], out_res, eff_dsl_msg, prev_deals=copy.deepcopy(previous.get('deals') or []),
                            prev_deal_seq=int(previous.get('deal_seq') or 0),
                            deal_condition_rule=self._money_deal_rule(eff_dsl_msg))
        return out_res, out_tag

    def _money_deal_rule(self, msg) -> str | None:
        """成交条件规则以本条消息为准，否则取本引擎（或共享工作流来源）配置；不得回落到进程环境默认值。"""
        rule = validate_deal_condition_rule(msg.get('deal_condition_rule') if isinstance(msg, dict) else None)
        if not rule and self is not None:
            rule = validate_deal_condition_rule((self.workflow_source or self).deal_condition_rule)
        return rule or None

    @staticmethod
    def _dify_slim_enabled() -> bool:
        val = (os.environ.get('DIFY_INPUT_SLIM') or '1').strip().lower()
        return val not in ('0', 'false', 'no', 'off')

    @staticmethod
    def _extract_reply_mid(message: dict) -> str | None:
        """统一提取消息引用/撤回目标 message_id，覆盖全部宿主与工作流字段。"""
        if not isinstance(message, dict):
            return None
        ref = message.get('reply_reference')
        reply_snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else {}
        reply_ctx = message.get('reply_context') if isinstance(message.get('reply_context'), dict) else {}
        for cand in (
            message.get('reply_to_message_id'),
            ref.get('message_id') if isinstance(ref, dict) else None,
            reply_snap.get('message_id'),
            reply_ctx.get('message_id'),
            message.get('withdrawn_message_id'),
        ):
            if cand is not None:
                s = str(cand).strip()
                if s:
                    return s
        return None

    @staticmethod
    def _deal_message_ids(deal: dict) -> set[str]:
        mids: set[str] = set()
        if not isinstance(deal, dict):
            return mids
        for mk in ('message_id', 'source_message_id', 'created_message_id', 'updated_message_id', 'confirmed_message_id'):
            v = deal.get(mk)
            if v:
                mids.add(str(v))
        for lk in ('source_message_ids', 'message_ids'):
            vals = deal.get(lk)
            if isinstance(vals, (list, tuple, set)):
                mids.update(str(x) for x in vals if x)
        return mids

    @staticmethod
    def _dify_history_window(history: list[dict], reply_mid: str | None, *, window: int | None = None) -> list[dict]:
        if window is not None:
            win = max(2, int(window))
        else:
            try:
                win = max(2, min(16, int(os.environ.get('DIFY_HISTORY_WINDOW') or 8)))
            except ValueError:
                win = 8
        if len(history) <= win:
            return list(history)
        tail = history[-win:]
        if reply_mid and not any(isinstance(h, dict) and h.get('message_id') == reply_mid for h in tail):
            ref_hit = next((h for h in history[:-win] if isinstance(h, dict) and h.get('message_id') == reply_mid), None)
            if ref_hit is not None:
                return [ref_hit, *tail]
        return list(tail)

    @classmethod
    def _prepare_dify_money_wire(cls, message: dict, prev_state: dict, history: list[dict]) -> tuple[dict, list[dict], dict | None]:
        """发送给 Dify HTTP 前无损裁剪资金历史状态，减少本地模型输入 token 避免格式漂移。"""
        reply_mid = cls._extract_reply_mid(message)
        if not cls._dify_slim_enabled() or not isinstance(prev_state, dict) or not prev_state:
            return prev_state, cls._dify_history_window(history, reply_mid, window=16), None
        wire_hist = cls._dify_history_window(history, reply_mid)
        # 跨日引用轮次含 _reference_state 信封：直接跳过今日瘦身裁剪，避免日桶混并
        if prev_state.get('_reference_state'):
            return prev_state, wire_hist, None
        inqs = prev_state.get('inquiries') if isinstance(prev_state.get('inquiries'), list) else []
        quotes = prev_state.get('quotes') if isinstance(prev_state.get('quotes'), list) else []
        bqs = prev_state.get('business_quotes') if isinstance(prev_state.get('business_quotes'), dict) else {}
        if len(inqs) <= 6 and len(quotes) <= 8 and len(bqs) <= 10:
            return prev_state, wire_hist, None

        raw_txt = str(message.get('raw_text') or '')
        collective = bool(re.search(r'全部|全都|都|all|这几笔|两笔|三笔|四笔|第[一二三四五六七八九1-9]笔|刚才|分别|同时', raw_txt, re.I))
        inq_cap = 16 if collective else 5
        quote_cap = 10 if collective else 6

        pins: set[str] = set()
        for k in ('focus_id', 'focus_inquiry_id', 'focus_quote_id'):
            if prev_state.get(k):
                pins.add(str(prev_state[k]))
        pq = prev_state.get('pending_question')
        if isinstance(pq, dict) and pq.get('target_id'):
            pins.add(str(pq['target_id']))
        if message.get('target_quote_id'):
            pins.add(str(message['target_quote_id']))
        pins.update(str(x) for x in (prev_state.get('active_offer_ids') or ()) if x)
        cf = prev_state.get('conversation_focus')
        if isinstance(cf, dict):
            pins.update(str(x) for x in (cf.get('group_ids') or ()) if x)
        deals = prev_state.get('deals') if isinstance(prev_state.get('deals'), list) else []
        if reply_mid:
            pins.update(str(x) for x in ((prev_state.get('message_quote_links') or {}).get(reply_mid) or ()) if x)
            for qid, rec in bqs.items():
                if isinstance(rec, dict) and reply_mid in (rec.get('message_ids') or ()):
                    pins.add(str(qid))
                    if rec.get('entity_id'):
                        pins.add(str(rec['entity_id']))
            for d in deals:
                if not isinstance(d, dict):
                    continue
                if reply_mid in cls._deal_message_ids(d):
                    if d.get('deal_id'):
                        pins.add(str(d['deal_id']))
                    if d.get('inquiry_id'):
                        pins.add(str(d['inquiry_id']))
                    if d.get('business_quote_id'):
                        pins.add(str(d['business_quote_id']))
        for ref_id in list(pins):
            rec = bqs.get(ref_id)
            if isinstance(rec, dict) and rec.get('entity_id'):
                pins.add(str(rec['entity_id']))
        for d in deals:
            if not isinstance(d, dict):
                continue
            if (d.get('deal_id') and str(d['deal_id']) in pins) or (d.get('business_quote_id') and str(d['business_quote_id']) in pins):
                if d.get('deal_id'):
                    pins.add(str(d['deal_id']))
                if d.get('inquiry_id'):
                    pins.add(str(d['inquiry_id']))

        non_cancelled = [i for i in inqs if isinstance(i, dict) and i.get('status') != 'cancelled']
        recent_inq_ids = {i.get('inquiry_id') for i in non_cancelled[-inq_cap:] if i.get('inquiry_id')}
        kept_inqs = []
        kept_inq_ids: set[str] = set()
        for i in inqs:
            if not isinstance(i, dict):
                continue
            iid = i.get('inquiry_id')
            is_keep = (
                iid in pins or i.get('business_quote_id') in pins or iid in recent_inq_ids
                or i.get('status') in ('draft', 'needs_clarification')
                or bool(reply_mid and reply_mid in (i.get('created_message_id'), i.get('updated_message_id')))
            )
            if not is_keep:
                continue
            if iid:
                kept_inq_ids.add(iid)
            if i.get('business_quote_id'):
                pins.add(str(i['business_quote_id']))
            if i.get('source_quote_id'):
                pins.add(str(i['source_quote_id']))
            rp = (i.get('field_sources') or {}).get('rate_pct')
            if isinstance(rp, dict) and rp.get('quote_id'):
                pins.add(str(rp['quote_id']))
            # 保留引擎已 [-2:] 限长的 inquiry['history']，防止 Dify 侧自确认校验与分档回溯盲视
            kept_inqs.append(i)

        active_quotes = [q for q in quotes if isinstance(q, dict) and q.get('status') not in ('cancelled', 'withdrawn') and not q.get('superseded_by_quote_id')]
        latest_td = {}
        for q in active_quotes:
            qf = q.get('fields') or {}
            if qf.get('tenor') and q.get('quote_id'):
                latest_td[(qf.get('tenor'), qf.get('funding_direction'))] = q['quote_id']
        recent_q_ids = {q.get('quote_id') for q in active_quotes[-quote_cap:] if q.get('quote_id')} | set(latest_td.values())
        kept_quotes = []
        kept_quote_ids: set[str] = set()
        for q in quotes:
            if not isinstance(q, dict):
                continue
            qid = q.get('quote_id')
            is_keep = (
                qid in pins or q.get('business_quote_id') in pins or qid in recent_q_ids
                or bool(reply_mid and q.get('source_message_id') == reply_mid)
            )
            if not is_keep:
                continue
            if qid:
                kept_quote_ids.add(qid)
            if q.get('business_quote_id'):
                pins.add(str(q['business_quote_id']))
            kept_quotes.append(q)

        kept_eids = kept_inq_ids | kept_quote_ids | pins
        kept_bqs = {
            qid: rec for qid, rec in bqs.items()
            if qid in kept_eids or (isinstance(rec, dict) and rec.get('entity_id') in kept_eids)
        }
        recent_deal_ids = {d.get('deal_id') for d in deals[-6:] if isinstance(d, dict) and d.get('deal_id')}
        kept_deals = [
            d for d in deals
            if isinstance(d, dict) and (
                d.get('deal_id') in recent_deal_ids
                or d.get('deal_id') in pins
                or d.get('inquiry_id') in kept_inq_ids
                or bool(reply_mid and reply_mid in cls._deal_message_ids(d))
            )
        ]

        colls = prev_state.get('collateral_records') if isinstance(prev_state.get('collateral_records'), list) else []
        recent_coll_ids = {c.get('record_id') for c in colls[-4:] if isinstance(c, dict) and c.get('record_id')}
        kept_colls = [
            c for c in colls if isinstance(c, dict) and (
                c.get('record_id') in recent_coll_ids
                or c.get('inquiry_id') in kept_inq_ids
                or bool(reply_mid and (c.get('source_message_id') == reply_mid or reply_mid in (c.get('source_message_ids') or ())))
                or any(isinstance(b, dict) and any(b.get(bk) and str(b[bk]) in raw_txt for bk in ('bond_code', 'bond_name_raw')) for b in (c.get('bond_items') or ()))
            )
        ]

        needed_mids: set[str] = {m for m in (prev_state.get('last_message_id'), reply_mid) if m}
        for h in wire_hist:
            if isinstance(h, dict) and h.get('message_id'):
                needed_mids.add(h['message_id'])
        for i in kept_inqs:
            for mk in ('created_message_id', 'updated_message_id'):
                if i.get(mk):
                    needed_mids.add(i[mk])
            for p in (i.get('field_sources') or {}).values():
                if isinstance(p, dict):
                    needed_mids.update(x for x in (p.get('message_ids') or ()) if x)
                elif isinstance(p, list):
                    needed_mids.update(x for x in p if x)
        for q in kept_quotes:
            if q.get('source_message_id'):
                needed_mids.add(q['source_message_id'])
        for d in kept_deals:
            needed_mids.update(cls._deal_message_ids(d))
        for rec in kept_bqs.values():
            if isinstance(rec, dict):
                needed_mids.update(x for x in (rec.get('message_ids') or ()) if x)
        for c in kept_colls:
            if c.get('source_message_id'):
                needed_mids.add(c['source_message_id'])
            needed_mids.update(x for x in (c.get('source_message_ids') or ()) if x)
        sources = prev_state.get('sources') if isinstance(prev_state.get('sources'), dict) else {}
        kept_sources = {mid: src for mid, src in sources.items() if mid in needed_mids}
        links = prev_state.get('message_quote_links') if isinstance(prev_state.get('message_quote_links'), dict) else {}
        kept_links = {mid: val for mid, val in links.items() if mid in needed_mids}

        slim = dict(prev_state)
        slim['inquiries'] = kept_inqs
        slim['quotes'] = kept_quotes
        slim['business_quotes'] = kept_bqs
        slim['deals'] = kept_deals
        slim['collateral_records'] = kept_colls
        slim['sources'] = kept_sources
        slim['message_quote_links'] = kept_links
        pruned_meta = {
            'kept_inq_ids': kept_inq_ids,
            'kept_quote_ids': kept_quote_ids,
            'kept_bq_ids': set(kept_bqs.keys()),
            'kept_deal_ids': {d.get('deal_id') for d in kept_deals if d.get('deal_id')},
            'kept_coll_ids': {c.get('record_id') for c in kept_colls if c.get('record_id')},
            'needed_mids': set(needed_mids),
            'kept_source_mids': set(kept_sources.keys()),
            'kept_link_mids': set(kept_links.keys()),
        }
        return slim, wire_hist, pruned_meta

    @classmethod
    def _merge_restored_money_state(cls, prev_state: dict, returned_state: dict, pruned_meta: dict) -> None:
        """把发往 Dify 前裁剪的同日历史记录无损合并回 Dify 返回状态，绝不跨日串桶、绝不覆盖更新或复活已淘汰键。"""
        if not isinstance(prev_state, dict) or not isinstance(returned_state, dict):
            return
        if prev_state.get('business_date') != returned_state.get('business_date'):
            return
        # 1) 合并 inquiries（防僵尸复活：终态且非当轮/非焦点历史最多保留最近 20 条）
        ret_inqs = returned_state.get('inquiries') if isinstance(returned_state.get('inquiries'), list) else []
        ret_inq_ids = {i.get('inquiry_id') for i in ret_inqs if isinstance(i, dict) and i.get('inquiry_id')}
        dropped_inqs = [
            copy.deepcopy(i) for i in (prev_state.get('inquiries') or ())
            if isinstance(i, dict) and i.get('inquiry_id') and i['inquiry_id'] not in ret_inq_ids
            and i['inquiry_id'] not in pruned_meta.get('kept_inq_ids', set())
        ]
        if dropped_inqs:
            # 保留所有未结案询价；终态历史询价受窗口上限约束，避免架空工作流内部 _compact_money_state
            active_dropped = [i for i in dropped_inqs if i.get('status') not in ('cancelled', 'completed', 'confirmed', 'filled', 'expired')]
            term_dropped = [i for i in dropped_inqs if i.get('status') in ('cancelled', 'completed', 'confirmed', 'filled', 'expired')][-20:]
            keep_dropped_ids = {i.get('inquiry_id') for i in active_dropped} | {i.get('inquiry_id') for i in term_dropped}
            dropped_inqs = [i for i in dropped_inqs if i.get('inquiry_id') in keep_dropped_ids]
            returned_state['inquiries'] = dropped_inqs + ret_inqs
        # 2) 合并 quotes（同源防僵尸窗口：终态报价最多保留最近 24 条）
        ret_qs = returned_state.get('quotes') if isinstance(returned_state.get('quotes'), list) else []
        ret_q_ids = {q.get('quote_id') for q in ret_qs if isinstance(q, dict) and q.get('quote_id')}
        dropped_qs = [
            copy.deepcopy(q) for q in (prev_state.get('quotes') or ())
            if isinstance(q, dict) and q.get('quote_id') and q['quote_id'] not in ret_q_ids
            and q['quote_id'] not in pruned_meta.get('kept_quote_ids', set())
        ]
        if dropped_qs:
            active_dq = [q for q in dropped_qs if q.get('status') not in ('cancelled', 'withdrawn') and not q.get('superseded_by_quote_id')]
            term_dq = [q for q in dropped_qs if q.get('status') in ('cancelled', 'withdrawn') or q.get('superseded_by_quote_id')][-24:]
            keep_dq_ids = {q.get('quote_id') for q in active_dq} | {q.get('quote_id') for q in term_dq}
            dropped_qs = [q for q in dropped_qs if q.get('quote_id') in keep_dq_ids]
            returned_state['quotes'] = dropped_qs + ret_qs
        # 3) 合并 deals / collateral_records
        for list_key, id_key, kept_key in (
            ('deals', 'deal_id', 'kept_deal_ids'),
            ('collateral_records', 'record_id', 'kept_coll_ids'),
        ):
            ret_list = returned_state.get(list_key) if isinstance(returned_state.get(list_key), list) else []
            ret_ids = {x.get(id_key) for x in ret_list if isinstance(x, dict) and x.get(id_key)}
            dropped = [
                copy.deepcopy(x) for x in (prev_state.get(list_key) or ())
                if isinstance(x, dict) and x.get(id_key) and x[id_key] not in ret_ids
                and x[id_key] not in pruned_meta.get(kept_key, set())
            ]
            if dropped:
                returned_state[list_key] = dropped + ret_list

        # 4) 按合回后的存活实体集合收口合并 business_quotes / sources / message_quote_links，
        #    严禁复活已送出却被工作流主动淘汰的键，也严禁带回孤儿历史键。
        live_inqs = returned_state.get('inquiries') if isinstance(returned_state.get('inquiries'), list) else []
        live_qs = returned_state.get('quotes') if isinstance(returned_state.get('quotes'), list) else []
        live_deals = returned_state.get('deals') if isinstance(returned_state.get('deals'), list) else []
        live_colls = returned_state.get('collateral_records') if isinstance(returned_state.get('collateral_records'), list) else []

        live_entity_ids: set[str] = set()
        live_bq_ids: set[str] = set()
        live_mids: set[str] = set()
        if returned_state.get('last_message_id'):
            live_mids.add(str(returned_state['last_message_id']))
        for k in ('focus_id', 'focus_inquiry_id', 'focus_quote_id'):
            if returned_state.get(k):
                live_entity_ids.add(str(returned_state[k]))
                live_bq_ids.add(str(returned_state[k]))
        for x in (returned_state.get('active_offer_ids') or ()):
            if x:
                live_entity_ids.add(str(x))
                live_bq_ids.add(str(x))

        for i in live_inqs:
            if not isinstance(i, dict):
                continue
            if i.get('inquiry_id'):
                live_entity_ids.add(str(i['inquiry_id']))
            if i.get('business_quote_id'):
                live_bq_ids.add(str(i['business_quote_id']))
            if i.get('source_quote_id'):
                live_entity_ids.add(str(i['source_quote_id']))
                live_bq_ids.add(str(i['source_quote_id']))
            for mk in ('created_message_id', 'updated_message_id'):
                if i.get(mk):
                    live_mids.add(str(i[mk]))
            for p in (i.get('field_sources') or {}).values():
                if isinstance(p, dict):
                    if p.get('quote_id'):
                        live_entity_ids.add(str(p['quote_id']))
                        live_bq_ids.add(str(p['quote_id']))
                    live_mids.update(str(x) for x in (p.get('message_ids') or ()) if x)
                elif isinstance(p, list):
                    live_mids.update(str(x) for x in p if x)
        for q in live_qs:
            if not isinstance(q, dict):
                continue
            if q.get('quote_id'):
                live_entity_ids.add(str(q['quote_id']))
            if q.get('business_quote_id'):
                live_bq_ids.add(str(q['business_quote_id']))
            if q.get('source_message_id'):
                live_mids.add(str(q['source_message_id']))
        for d in live_deals:
            if not isinstance(d, dict):
                continue
            if d.get('deal_id'):
                live_entity_ids.add(str(d['deal_id']))
            if d.get('inquiry_id'):
                live_entity_ids.add(str(d['inquiry_id']))
            if d.get('business_quote_id'):
                live_bq_ids.add(str(d['business_quote_id']))
            live_mids.update(cls._deal_message_ids(d))
        for c in live_colls:
            if not isinstance(c, dict):
                continue
            if c.get('record_id'):
                live_entity_ids.add(str(c['record_id']))
            if c.get('inquiry_id'):
                live_entity_ids.add(str(c['inquiry_id']))
            if c.get('source_message_id'):
                live_mids.add(str(c['source_message_id']))
            live_mids.update(str(x) for x in (c.get('source_message_ids') or ()) if x)

        sent_bq_ids = set(pruned_meta.get('kept_bq_ids') or ())
        prev_bqs = prev_state.get('business_quotes')
        if isinstance(prev_bqs, dict):
            ret_bqs = returned_state.setdefault('business_quotes', {})
            if isinstance(ret_bqs, dict):
                for bq_id, bq_val in prev_bqs.items():
                    if bq_id in ret_bqs or bq_id in sent_bq_ids:
                        continue
                    ent_id = str(bq_val.get('entity_id')) if isinstance(bq_val, dict) and bq_val.get('entity_id') else ''
                    if str(bq_id) in live_bq_ids or (ent_id and ent_id in live_entity_ids):
                        ret_bqs[bq_id] = copy.deepcopy(bq_val)
                for bq_val in ret_bqs.values():
                    if isinstance(bq_val, dict):
                        live_mids.update(str(x) for x in (bq_val.get('message_ids') or ()) if x)

        sent_mids = set(pruned_meta.get('needed_mids') or ())
        sent_src_mids = sent_mids | set(pruned_meta.get('kept_source_mids') or ())
        prev_sources = prev_state.get('sources')
        if isinstance(prev_sources, dict):
            ret_sources = returned_state.setdefault('sources', {})
            if isinstance(ret_sources, dict):
                for mid, src_val in prev_sources.items():
                    if mid in ret_sources or mid in sent_src_mids:
                        continue
                    if str(mid) in live_mids:
                        ret_sources[mid] = copy.deepcopy(src_val)

        sent_link_mids = sent_mids | set(pruned_meta.get('kept_link_mids') or ())
        prev_links = prev_state.get('message_quote_links')
        if isinstance(prev_links, dict):
            ret_links = returned_state.setdefault('message_quote_links', {})
            if isinstance(ret_links, dict):
                for mid, link_val in prev_links.items():
                    if mid in ret_links or mid in sent_link_mids:
                        continue
                    if str(mid) in live_mids:
                        ret_links[mid] = copy.deepcopy(link_val)

    @classmethod
    def _prepare_dify_spot_wire(cls, message: dict, prev_state: dict, history: list[dict]) -> tuple[dict, list[dict], dict | None]:
        """发送给 Dify HTTP 前裁剪现券历史窗口。

        现券工作流内部已有精确的 _compact_spot_state 滑动窗口与 3600 token textprompt 预算裁剪，
        且 Dify Start/pre 节点为 Python 沙箱不消耗 LLM Token。宿主层不再截断并全量合回
        state['inquiries']/quotes/bond_anchors，避免架空引擎淘汰机制引发已结案僵尸询价复活。
        """
        reply_mid = cls._extract_reply_mid(message)
        if not cls._dify_slim_enabled() or not isinstance(prev_state, dict) or not prev_state:
            return prev_state, cls._dify_history_window(history, reply_mid, window=16), None
        wire_hist = cls._dify_history_window(history, reply_mid)
        return prev_state, wire_hist, None

    @staticmethod
    def _merge_restored_spot_state(prev_state: dict, returned_state: dict, pruned_meta: dict) -> None:
        if not isinstance(prev_state, dict) or not isinstance(returned_state, dict):
            return
        active_statuses = {'inquiring', 'negotiating', 'matched'}
        for list_key, id_key, kept_key in (
            ('inquiries', 'inquiry_id', 'kept_inq_ids'),
            ('quotes', 'quote_id', 'kept_quote_ids'),
        ):
            ret_list = returned_state.get(list_key) if isinstance(returned_state.get(list_key), list) else []
            ret_ids = {x.get(id_key) for x in ret_list if isinstance(x, dict) and x.get(id_key)}
            dropped = [
                copy.deepcopy(x) for x in (prev_state.get(list_key) or ())
                if isinstance(x, dict) and x.get(id_key) and x[id_key] not in ret_ids
                and x[id_key] not in pruned_meta.get(kept_key, set())
            ]
            if dropped:
                if list_key == 'inquiries':
                    # 绝不复活超出引擎最近 10 条淘汰窗口的已结案终态历史询价
                    ret_term_cnt = sum(1 for x in ret_list if isinstance(x, dict) and x.get('status') not in active_statuses)
                    allow_term = max(0, 10 - ret_term_cnt)
                    act_drop = [x for x in dropped if x.get('status') in active_statuses]
                    term_drop = [x for x in dropped if x.get('status') not in active_statuses][-allow_term:] if allow_term else []
                    keep_ids = {x.get(id_key) for x in act_drop} | {x.get(id_key) for x in term_drop}
                    dropped = [x for x in dropped if x.get(id_key) in keep_ids]
                if dropped:
                    returned_state[list_key] = dropped + ret_list
        prev_anc = prev_state.get('bond_anchors')
        if isinstance(prev_anc, dict):
            ret_anc = returned_state.setdefault('bond_anchors', {})
            if isinstance(ret_anc, dict):
                for ak, av in prev_anc.items():
                    if ak not in ret_anc and ak not in pruned_meta.get('kept_anchor_keys', set()):
                        ret_anc[ak] = copy.deepcopy(av)
