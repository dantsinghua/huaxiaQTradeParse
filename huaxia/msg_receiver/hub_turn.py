"""SessionEngineHub 单轮会话串行解析、私聊身份绑定、附件处理与批量顺序解析。"""

from __future__ import annotations

import base64
from collections import OrderedDict
from contextlib import ExitStack
import copy
import hashlib
import json
import os
import re
import time
import uuid

from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields
from huaxia.context_engine import _instant, _scope_date
from huaxia.conversation_storage import (
    clean_money_state,
    money_turn_input,
    money_write_day,
    rejected_reference,
    repo_parser_state,
)
from huaxia.mq_publisher import MqQueuePublisher
from huaxia.msg_receiver._facade import facade_attr
from huaxia.msg_receiver.common import (
    ImAttachmentRollbackError,
    _parse_bool_flag,
    _unparsed_message_result,
    spot_vision_setting,
    utc_now_iso,
)
from huaxia.msg_receiver.ui_views import (
    _restore_money_prices,
    build_money_ui_view,
    build_spot_ui_view,
)
from huaxia.parser_router import DOMAIN_TO_PARSER
from huaxia.persistence import (
    MessageIdConflictError,
    StorageConflictError,
    compute_immutable_message_sha256,
    epoch_ms_now,
    image_meta_from_payload,
)
from huaxia.repo_parser.business_view import build_repo_business_rows
from huaxia.repo_parser.fuzzy_enrichment import (
    enrich_authoritative_ocr_result as _default_enrich_authoritative_ocr_result,
    enrich_repo_result_with_fuzzy_entities,
    reconcile_ocr_review_flags,
)
from huaxia.repo_parser.mq_format import (
    build_repo_mq_messages as _default_build_repo_mq_messages,
    build_repo_raw_message_mq_item,
)
from huaxia.repo_parser.ocr_projection import complete_ocr_rows
from huaxia.repo_parser.targets import money_effect_blocked
from huaxia.session_dispatcher import build_session_pair_id
from huaxia.spot_reference import add_reference_risk, prepare_reference
from huaxia.terminal_messages import history_message, terminal_session_id


class SessionHubTurnMixin:
    """单轮解析、会话锁内归约与锁外外发（下游推送 / Kafka MQ / Journal）。"""

    @staticmethod
    def _is_qidian_pair(sess: dict, message: dict) -> bool:
        """企点旧批次以账号和会话号配对，群聊标志逐条传入。"""
        return bool(
            message.get('collector_id') and not message.get('im')
            and message.get('source_account_id') == message.get('our_trader_name')
            and message.get('conversation_id') == message.get('counterparty_name')
            and sess['session_id'] == build_session_pair_id(message['source_account_id'], message['conversation_id'])
        )

    @staticmethod
    def _bind_private_session(sess: dict, message: dict, payload: dict, *, manual_pair=False) -> None:
        """仅在已锁定并刷新会话后绑定身份，先核验明确值，再补齐省略值。"""
        previous = next((turn['message'] for turn in reversed(sess['turns'])
                         if sess['domain'] != 'money_market' or not rejected_reference(turn.get('engine_result') or {})), {})
        if not sess['total_turns'] or (not previous and not sess.get('state')
                                      and sess['total_turns'] == len(sess['turns'])):
            sess.update(our_party=message['our_trader_name'], counterparty=message['counterparty_name'])
            # 只标记静态页面生成、尚未带账号的显示名会话。已有明确账号即使与显示名相同也不能换号。
            ours, peer = sess['our_party'], sess['counterparty']
            sess['_manual_display_only'] = (
                sess['domain'] == 'money_market' and message['conversation_type'] == 'single'
                and re.fullmatch(r'static-[0-9a-f]{32}', message['message_id']) is not None
                and ours != peer and all(re.search(r'[\u3400-\u9fff]', name) for name in (ours, peer))
                and payload.get('our_party') == ours and payload.get('counterparty') == peer
                and sess['session_id'] == message['conversation_id'] == terminal_session_id(ours, peer)
                and not any(payload.get(k) for k in ('source_account_id', 'counterparty_id', 'self_id', 'peer_id', 'sender_id',
                                                     'collector_id', 'source_id', 'im', 'our_institution',
                                                     'counterparty_institution', 'sender_org', 'receiver_org'))
            )
            return
        previous_group = previous.get('conversation_type') == 'group'
        is_group = message.get('conversation_type') == 'group'
        if previous and (previous_group or is_group):
            prior_pair = SessionHubTurnMixin._is_qidian_pair(sess, previous)
            current_pair = SessionHubTurnMixin._is_qidian_pair(sess, message)
            if previous_group and is_group and not (prior_pair or current_pair):
                return
            # 连续群消息也须核实旧模板的来源和双方，不能借上一条群消息跳过私聊保护。
            if not (prior_pair and current_pair and previous['collector_id'] == message['collector_id']):
                raise ValueError('SESSION_IDENTITY_CONFLICT')
        state = sess.get('state') or {}
        im = message.get('im') or {}
        prior_im = previous.get('im') or {}
        bound_self = previous.get('self_id')
        if manual_pair and (bound_self or (sess.get('_manual_display_only') and sess['total_turns'] == 1)):
            if (previous.get('conversation_id') != message['conversation_id']
                    or previous.get('source_account_id') != sess['our_party']
                    or (bound_self and (bound_self != im['self_id'] or previous.get('counterparty_id') != im['peer_id']))):
                raise ValueError('SESSION_IDENTITY_CONFLICT')
            # 引擎继续沿用显示名对应的原账本，原生账号单独钉住，后续手工轮次和持久化重载均保留。
            message.update(self_id=im['self_id'], source_account_id=sess['our_party'],
                           our_trader_name=sess['our_party'], counterparty_name=sess['counterparty'],
                           sender_name=sess['our_party'])
            return
        if bound_self:
            message['self_id'] = bound_self
        for field, explicit in (
            ('source_account_id', payload.get('source_account_id') or payload.get('self_id') or im.get('self_id')),
            ('counterparty_id', message.get('counterparty_id')),
            ('conversation_id', payload.get('conversation_id')),
        ):
            bound = previous.get(field) or state.get(field)
            if bound and str(explicit or '').strip() and str(explicit).strip() != bound:
                raise ValueError('SESSION_IDENTITY_CONFLICT')
            if bound:
                message[field] = bound
        # IM 以稳定账号为准，收发两端可能只在一端带昵称。手填私聊的双方姓名同样须匹配。
        for field, label, direction, im_key in (
            ('our_trader_name', 'our_party', 'sent', 'self_id'),
            ('counterparty_name', 'counterparty', 'received', 'peer_id'),
        ):
            bound = sess[label]
            value = str(payload.get(label) or payload.get(field) or '').strip()
            if value and value != bound:
                if not (im.get(im_key) and str(im[im_key]) == str(prior_im.get(im_key))):
                    raise ValueError('SESSION_IDENTITY_CONFLICT')
            if not value:
                old_name = message[field]
                message[field] = bound
                if message['message_direction'] == direction and message['sender_name'] == old_name:
                    message['sender_name'] = bound
                    if not payload.get('sender_id'):
                        message['sender_id'] = bound

    def _select_money_date_bucket(self, sess: dict, message: dict) -> tuple[str, dict | None, list[dict]]:
        return money_turn_input(message, sess['states_by_date'], sess['histories_by_date'])

    def _prior_turn(self, sess, message, images):
        """同一私聊、同一代次的重投只读原快照。热窗口外按主键回查，禁止二次归约和外发。"""
        mid = message['message_id']
        prior = next((turn for turn in reversed(sess['turns'])
                      if (turn.get('message') or {}).get('message_id') == mid), None)
        if (prior is None and sess['total_turns'] > len(sess['turns'])
                and hasattr(self.db_store, 'load_tester_turn')):
            stored = self.db_store.load_tester_turn(sess['domain'], sess['session_id'], mid)
            if stored and stored[1].get('session_epoch') == sess['session_epoch']:
                prior = stored[1]
        if prior:
            prior_images = (sess.get('_image_inputs') or {}).get(mid)
            if (prior_images is None and (images or prior['message'].get('content_type') in ('mixed', 'image'))
                    and hasattr(self.db_store, 'body_image_metadata')):
                prior_images = self.db_store.body_image_metadata(
                    sess['domain'], sess['session_id'], sess['session_epoch'], mid)
            if (compute_immutable_message_sha256(prior['message'], images=prior_images)
                    != compute_immutable_message_sha256(message, images=images)):
                raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
        return prior

    def parse_message(self, payload: dict, *, sync_claim: tuple[str, str] | None = None) -> dict:
        queue_claim = getattr(self._tls, 'queue_claim', None)
        self._tls.queue_claim = None
        req_llm_override = (
            _parse_bool_flag(payload.get('llm_enabled'), True)
            if 'llm_enabled' in payload and payload.get('llm_enabled') is not None
            else None
        )
        if isinstance(payload.get('attachments'), list):
            payload = self._materialize_attachments(payload)
        verified_files = payload.get('verified_files') if isinstance(payload.get('verified_files'), list) else None
        domain, session_id, message = self.normalize_inbound_message(payload)
        # 同步入口也可能与另一服务实例争用同一会话。只对未提交的轮次冲突重试，
        # 重用本次已规范化的消息编号和时间。租约冲突交由队列处理，重置绝不重放。
        for attempt in range(3):
            try:
                return self._parse_turn(payload, domain, session_id, copy.deepcopy(message), queue_claim,
                                        req_llm_override, verified_files, sync_claim)
            except StorageConflictError as exc:
                if queue_claim is not None or str(exc) != 'SESSION_TURN_CHANGED' or attempt == 2:
                    raise

    def _parse_turn(self, payload, domain, session_id, message, queue_claim, req_llm_override, verified_files,
                    sync_claim=None):
        avail_images = self._extract_available_images(payload)
        image_meta = image_meta_from_payload(payload.get('original_images'))
        raw_mq_request = None
        with self._hold_session_ref(
            domain,
            session_id,
            our_party=message['our_trader_name'],
            counterparty=message['counterparty_name'],
        ) as live_session:
            with live_session['lock']:
                cached = (live_session['session_epoch'], live_session['total_turns'])
                head = cached
                if queue_claim is not None:
                    head = queue_claim['session_head']
                elif hasattr(self.db_store, 'session_head'):
                    head = self.db_store.session_head(domain, session_id)
                if head != cached:
                    # 上一轮可能已由其他进程完成，先刷新缓存，避免用旧状态覆盖已提交轮次。
                    loaded = self.db_store.load_session(domain, session_id, max_turns=self._max_turns_per_session)
                    if loaded is None:
                        if queue_claim is not None:
                            with self._registry_lock:
                                if (
                                    self._sessions.get((domain, session_id)) is live_session
                                    and int(live_session.get('active_refs', 0)) <= 1
                                ):
                                    self._sessions.pop((domain, session_id), None)
                            raise StorageConflictError('QUEUE_SESSION_CHANGED')
                        # P1-13: 同步路径遇远端 purge=True 清库时就地重置过期内存会话并继续本轮；
                        # 同步路径仍由当前活跃会话持有 lock/active_refs，严禁在重置前 pop 出 _sessions（避免并发线程新建第二把锁）。
                        live_session['state'] = None
                        live_session['history'] = []
                        live_session['states_by_date'].clear()
                        live_session['histories_by_date'].clear()
                        live_session.pop('money_prices_by_date', None)
                        live_session.pop('_image_inputs', None)
                        live_session.pop('im_last_order', None)
                        live_session['turns'] = []
                        live_session['total_turns'] = 0
                        live_session['session_epoch'] = ''
                        live_session['updated_at'] = utc_now_iso()
                        summary_snap_r = self._make_session_summary(live_session)
                        detail_snap_r = self._make_session_detail(live_session)
                        with self._registry_lock:
                            live_session['_summary_snapshot'] = summary_snap_r
                            live_session['_detail_snapshot'] = detail_snap_r
                            if self._sessions.get((domain, session_id)) is None:
                                self._sessions[(domain, session_id)] = live_session
                    else:
                        live_session.pop('money_prices_by_date', None)
                        live_session.pop('_image_inputs', None)
                        live_session.pop('im_last_order', None)
                        live_session.update(loaded)
                        detail_snap_l = self._make_session_detail(live_session)
                        with self._registry_lock:
                            live_session['_summary_snapshot'] = self._make_session_summary(live_session)
                            live_session['_detail_snapshot'] = detail_snap_l
                # 浅拷贝会话顶层与多日索引，仅复制本日及显式引用日 / 现券状态；
                # 引擎可能原地修改状态，只有提交成功才让其他请求看见本轮结果。
                sess = {
                    k: v
                    for k, v in live_session.items()
                    if k not in ('lock', 'active_refs', '_summary_snapshot', '_detail_snapshot')
                }
                sess['turns'] = list(live_session['turns'])
                sess['states_by_date'] = OrderedDict(live_session.get('states_by_date') or ())
                sess['histories_by_date'] = OrderedDict(live_session.get('histories_by_date') or ())
                if 'money_prices_by_date' in live_session:
                    sess['money_prices_by_date'] = dict(live_session['money_prices_by_date'])
                manual_event = payload.get('_manual_im_event') if sync_claim is not None else None
                self._bind_private_session(sess, message, payload, manual_pair=bool(manual_event))
                prior = self._prior_turn(sess, message, image_meta)
                if prior:
                    if queue_claim is not None and not self.db_store.finish_queued_qidian_message(queue_claim):
                        raise StorageConflictError('QUEUE_LEASE_LOST')
                    if sync_claim is not None:
                        if self.db_store is not None:
                            self.db_store.finish_sync_message(sync_claim)
                        else:
                            self._remember_sync(sync_claim, domain, session_id, payload.get('time') or 0)
                    return copy.deepcopy(prior)
                ignored_group = message['conversation_type'] == 'group' and self._is_qidian_pair(sess, message)
                self._tls.last_parser_meta = None
                self.tester_jobs.phase('engine')
                with self._metrics_lock:
                    self._active_sessions += 1
                    if self._active_sessions > self._peak_parallel_sessions:
                        self._peak_parallel_sessions = self._active_sessions
                    active_now = self._active_sessions
                t0 = time.perf_counter()
                es_stack = ExitStack()
                try:
                    biz_es = es_stack.enter_context(self.borrow_business_es())
                    if domain == 'money_market':
                        target_bdate, prev_state, active_history = self._select_money_date_bucket(sess, message)
                    else:
                        target_bdate = ''
                        prev_state = copy.deepcopy(sess['state']) if sess.get('state') is not None else None
                        sess['history'] = list(sess.get('history') or ())
                        active_history = sess['history']

                    if domain == 'money_market' and isinstance(prev_state, dict) and any(
                        prev_state.get(k) and prev_state[k] != message.get(k)
                        for k in ('source_account_id', 'conversation_id')
                    ):
                        raise ValueError('SESSION_IDENTITY_CONFLICT')
                    self.logger.info(
                        '[INGRESS] domain=%s scope=%s dir=%s active_parallel_sessions=%d chars=%d',
                        domain,
                        hashlib.sha256(session_id.encode()).hexdigest()[:16],
                        message['message_direction'],
                        active_now,
                        len(message['raw_text']),
                    )
                    sess_epoch = sess.get('session_epoch') or ''
                    raw_mq_deliveries: list[dict] = []
                    prebuilt_mq_msgs: list[dict] = []
                    b_rows_pre: list[dict] | None = None
                    es_resolved: dict = {}

                    is_replay = (self.replay_scope is not None) or self._replay_mode
                    if domain == 'money_market' and not is_replay:
                        # 资金消息：原始消息与消息引用写入 `huaxia.repo.message`（同一会话同一 message_id 幂等只发一次）。
                        # 此处只在锁内准备报文；同步 Kafka 外发一律在本轮状态提交、释放会话锁后执行，
                        # Dify 失败或轮次冲突重试时不会提前发出。
                        raw_in_for_mq = {**payload, **message}
                        im_sub = payload.get('im') if isinstance(payload.get('im'), dict) else None
                        if im_sub and im_sub.get('message_id'):
                            raw_in_for_mq['message_id'] = str(im_sub['message_id'])
                            rep_mid = str(raw_in_for_mq.get('reply_to_message_id') or '')
                            sess_pref = f'{session_id}:'
                            if rep_mid.startswith(sess_pref):
                                raw_in_for_mq['reply_to_message_id'] = rep_mid[len(sess_pref):]
                        raw_mq_request = (
                            manual_event or (payload.get('_repo_raw_event') if queue_claim is not None else None) or raw_in_for_mq,
                            sess_epoch,
                            int(sess.get('total_turns', 0)) + 1,
                        )

                    memories = sess.setdefault('money_prices_by_date', {})
                    price_memory = memories.get(target_bdate, {})
                    eff_msg = message
                    if ignored_group or message.get('content_type') == 'file':
                        if domain == 'money_market' and prev_state:
                            prev_state = clean_money_state(prev_state)
                        engine_out = _unparsed_message_result(message, prev_state, group=ignored_group)
                        exec_tag = 'group-ignored' if ignored_group else 'attachment-only'
                        b_rows_pre = []
                        elapsed_ms = (time.perf_counter() - t0) * 1000.0
                        self._annotate_im_message(sess, message, engine_out)
                        ui_view = (facade_attr('build_spot_ui_view', build_spot_ui_view) if domain == 'spot_bond' else facade_attr('build_money_ui_view', build_money_ui_view))(message, engine_out, elapsed_ms)
                    elif domain == 'spot_bond':
                        src = self.workflow_source or self
                        with src._config_lock:
                            if src._workflow_cfg['spot_bond']['mode'] == 'dify' and req_llm_override is False:
                                raise ValueError('DIFY_MODE_LLM_DISABLE_FORBIDDEN')
                            eff_llm = src.llm_enabled if req_llm_override is None else (src.llm_enabled and req_llm_override)
                            spot_dify_client = src._dify_clients.get('spot_bond')
                            using_dify = bool(eff_llm and (
                                spot_dify_client is not None
                                or self.spot_engine_driver in ('msg_parser', 'bond_parser')
                                or (self.spot_engine_driver == 'auto' and not self.tester_sandbox
                                    and (os.environ.get('BOND_PARSER_URL') or os.environ.get('BOND_PARSER_DRIVER') or '').strip())
                            ))
                        eff_vision = self._effective_spot_vision(message, avail_images, using_dify)
                        if eff_vision is not None:
                            message['vision'] = eff_vision
                        if eff_vision == 'off':
                            avail_images = None
                        reply_ctx = self._build_reply_context(domain, session_id, sess, message)
                        if reply_ctx is not None:
                            message['reply_context'] = reply_ctx
                        if using_dify and spot_dify_client is not None:
                            effective_state, reference_risk = prev_state, None
                        else:
                            effective_state, reference_risk = prepare_reference(
                                message, prev_state, biz_es, active_history
                            )
                        engine_out, exec_tag = self._run_spot_engine(
                            message,
                            effective_state,
                            active_history,
                            image_paths=avail_images,
                            verified_files=verified_files,
                            llm_enabled_override=req_llm_override,
                        )
                        add_reference_risk(engine_out, reference_risk)
                        self._annotate_im_message(sess, message, engine_out)
                        eff_msg = self._effective_ocr_message(message, engine_out)
                        self.tester_jobs.phase('es')
                        p_meta_spot = getattr(self._tls, 'last_parser_meta', None)
                        is_sec_blocked_spot = engine_out.get('processing_status') == 'security_blocked'
                        already_bond_parser = isinstance(p_meta_spot, dict) and p_meta_spot.get('service') == 'bond_parser'
                        # 旧离线适配器只返回 OCR 文字，无业务行或工作流版本。正式流程产物禁止本地补判。
                        if (not is_sec_blocked_spot and not (p_meta_spot or {}).get('authoritative')
                                and eff_msg.get('raw_text') != message.get('raw_text')):
                            from huaxia.spot_bond_context import _current_text_exercise_flag, _current_text_settlement_raw
                            analysis = engine_out.setdefault('message_analysis', {})
                            analysis.setdefault('stated_exercise_flag', _current_text_exercise_flag(eff_msg.get('raw_text')))
                            analysis.setdefault('stated_settlement_raw', _current_text_settlement_raw(eff_msg.get('raw_text')))
                        if is_sec_blocked_spot or (engine_out.get('message_analysis') or {}).get('ignored_reason'):
                            es_resolved = {
                                'driver': 'security-blocked-skipped' if is_sec_blocked_spot else 'ignored',
                                'es_index': getattr(biz_es, 'es_index', ''),
                                'count': 0,
                                'counts_by_type': {},
                                'slots': {},
                                'items': [],
                                'elapsed_ms': 0.0,
                            }
                        elif isinstance(p_meta_spot, dict) and isinstance(p_meta_spot.get('es_resolved'), dict):
                            es_resolved = p_meta_spot['es_resolved']
                        elif (
                            isinstance(p_meta_spot, dict)
                            and p_meta_spot.get('authoritative')
                            and not engine_out.get('entity_lookup_requests')
                            and not engine_out.get('quote_results')
                            and not engine_out.get('current_results')
                            and not engine_out.get('deal_results')
                            and not engine_out.get('changes')
                            and not engine_out.get('business_rows')
                            and not (engine_out.get('message_analysis') or {}).get('bond_mentions')
                        ):
                            es_resolved = {
                                'driver': 'authoritative-empty-skipped',
                                'es_index': getattr(biz_es, 'es_index', ''),
                                'count': 0,
                                'counts_by_type': {},
                                'slots': {
                                    'our_account': None,
                                    'counterparty_account': None,
                                    'counterparty_institution': None,
                                    'focus_bond': None,
                                },
                                'bond_lookup': {},
                                'risk_flags': [],
                                'es_warnings': [],
                                'items': [],
                                'elapsed_ms': 0.0,
                            }
                        else:
                            es_resolved = biz_es.resolve_corpus_entities('spot_bond', eff_msg, engine_out)
                        # 正式工作流的 state 原样进入下一轮，ES 补全只在出站副本中进行。
                        if self.spot_engine_driver == 'auto' and not (p_meta_spot or {}).get('authoritative'):
                            if not is_sec_blocked_spot and not already_bond_parser:
                                engine_out = enrich_spot_result_with_quebee_fields(
                                    engine_out,
                                    message=eff_msg,
                                    fuzzy_service=biz_es,
                                    es_resolved=es_resolved,
                                )
                            engine_out['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
                            if not is_sec_blocked_spot and not is_replay:
                                if isinstance(p_meta_spot, dict) and p_meta_spot.get('mq_messages') is not None:
                                    prebuilt_mq_msgs = list(p_meta_spot['mq_messages'])
                                else:
                                    prebuilt_mq_msgs = facade_attr('build_quebee_mq_messages', build_quebee_mq_messages)(
                                        engine_out,
                                        message=eff_msg,
                                        session_id=session_id,
                                        session_epoch=sess_epoch,
                                    )
                                engine_out['quebee_messages'] = [copy.deepcopy(m['payload']) for m in prebuilt_mq_msgs]
                        else:
                            engine_out['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
                            if not is_sec_blocked_spot and not is_replay:
                                if isinstance(p_meta_spot, dict) and p_meta_spot.get('mq_messages') is not None:
                                    prebuilt_mq_msgs = list(p_meta_spot['mq_messages'])
                                else:
                                    enriched_copy = enrich_spot_result_with_quebee_fields(
                                        engine_out,
                                        message=eff_msg,
                                        fuzzy_service=biz_es,
                                        es_resolved=es_resolved,
                                    )
                                    prebuilt_mq_msgs = facade_attr('build_quebee_mq_messages', build_quebee_mq_messages)(
                                        enriched_copy,
                                        message=eff_msg,
                                        session_id=session_id,
                                        session_epoch=sess_epoch,
                                    )
                        if not is_sec_blocked_spot and not is_replay and (p_meta_spot or {}).get('authoritative'):
                            engine_out['quebee_messages'] = [copy.deepcopy(m['payload']) for m in prebuilt_mq_msgs]
                        elapsed_ms = (time.perf_counter() - t0) * 1000.0
                        if reference_risk or engine_out.get('quebee_fields_canonical'):
                            for flag in engine_out.get('issues') or []:
                                if flag.get('source') == 'bond_identity' and flag not in es_resolved.setdefault('risk_flags', []):
                                    es_resolved['risk_flags'].append(flag)
                        ui_view = facade_attr('build_spot_ui_view', build_spot_ui_view)(message, engine_out, elapsed_ms, es_entities=es_resolved)
                    else:
                        engine_state = (repo_parser_state(prev_state, sess['states_by_date'])
                                        if self._uses_repo_parser() else prev_state)
                        engine_out, exec_tag = self._run_money_engine(
                            message,
                            engine_state,
                            active_history,
                            image_paths=avail_images,
                            verified_files=verified_files,
                            llm_enabled_override=req_llm_override,
                        )
                        if engine_out.get('processing_status') != 'security_blocked':
                            target_bdate = money_write_day(message, prev_state, engine_out.get('state'))
                        # 以工作流选定的原日读取核销、行情和出站编号，不借用今日的同名账本。
                        prev_state = sess['states_by_date'].get(target_bdate) or {}
                        prev_deals_snap = copy.deepcopy(prev_state.get('deals') or [])
                        prev_deal_seq_snap = int(prev_state.get('deal_seq') or 0)
                        prev_mq_ledger_snap = copy.deepcopy(prev_state.get('_repo_mq_ledger') or {})
                        if prev_mq_ledger_snap and isinstance(engine_out.get('state'), dict):
                            engine_out['state'].setdefault('_repo_mq_ledger', prev_mq_ledger_snap)
                        self._annotate_im_message(sess, message, engine_out)
                        eff_msg = self._effective_ocr_message(message, engine_out)
                        self.tester_jobs.phase('es')
                        p_meta_repo = getattr(self._tls, 'last_parser_meta', None)
                        is_sec_blocked_repo = engine_out.get('processing_status') == 'security_blocked'
                        if is_sec_blocked_repo or (engine_out.get('message_analysis') or {}).get('ignored_reason'):
                            es_resolved = {
                                'driver': 'security-blocked-skipped' if is_sec_blocked_repo else 'ignored',
                                'es_index': getattr(biz_es, 'es_index', ''),
                                'count': 0,
                                'counts_by_type': {},
                                'slots': {},
                                'items': [],
                                'elapsed_ms': 0.0,
                            }
                            engine_out['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
                        elif (
                            isinstance(p_meta_repo, dict)
                            and p_meta_repo.get('mq_messages') is not None
                            and isinstance(p_meta_repo.get('es_resolved'), dict)
                        ):
                            es_resolved = p_meta_repo['es_resolved']
                            engine_out['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
                            prebuilt_mq_msgs = list(p_meta_repo['mq_messages'])
                            if p_meta_repo.get('business_rows') is not None:
                                b_rows_pre = list(p_meta_repo['business_rows'])
                        else:
                            remote = bool((p_meta_repo or {}).get('authoritative'))
                            has_post_ocr = bool(
                                eff_msg is not message
                                and eff_msg.get('ocr_text_normalized')
                                and eff_msg.get('raw_text') != message.get('raw_text')
                            )
                            if remote:
                                es_resolved = engine_out.get('es_entity_recognitions') or {}
                                # 与内网运行时一致：待澄清/阻断的消息不再后置查 ES，也不重写复核标签。
                                if (has_post_ocr and biz_es is not None
                                        and not money_effect_blocked(engine_out)):
                                    previous_flags = list(engine_out.get('review_flags') or [])
                                    if hasattr(biz_es, 'fuzzy_match') or hasattr(biz_es, 'fuzzy_match_cached'):
                                        enrich_authoritative_ocr_result = facade_attr(
                                            'enrich_authoritative_ocr_result',
                                            _default_enrich_authoritative_ocr_result,
                                        )
                                        engine_out, ocr_es = enrich_authoritative_ocr_result(
                                            engine_out,
                                            message=eff_msg,
                                            fuzzy_service=biz_es,
                                            previous_collaterals=(prev_state or {}).get('collateral_records'),
                                            prev_deals=prev_deals_snap,
                                            prev_deal_seq=prev_deal_seq_snap,
                                            deal_condition_rule=self._money_deal_rule(eff_msg),
                                        )
                                        es_resolved = ocr_es
                                    else:
                                        ocr_es = biz_es.resolve_corpus_entities('money_market', eff_msg, engine_out)
                                        if isinstance(ocr_es, dict):
                                            merged_slots = dict(ocr_es.get('slots') or {})
                                            for sk, sv in (es_resolved.get('slots') or {}).items():
                                                if sv:
                                                    merged_slots[sk] = sv
                                            merged_lookup = dict(ocr_es.get('bond_lookup') or {})
                                            for bk, bv in (es_resolved.get('bond_lookup') or {}).items():
                                                if bv:
                                                    merged_lookup[bk] = bv
                                            merged_items = list(es_resolved.get('items') or [])
                                            seen_eids = {
                                                (it.get('entity_type'), it.get('entity_id') or it.get('code'))
                                                for it in merged_items if isinstance(it, dict)
                                            }
                                            for it in ocr_es.get('items') or []:
                                                if isinstance(it, dict):
                                                    ek = (it.get('entity_type'), it.get('entity_id') or it.get('code'))
                                                    if ek not in seen_eids:
                                                        seen_eids.add(ek)
                                                        merged_items.append(it)
                                            merged_risks = list(es_resolved.get('risk_flags') or [])
                                            for rf in ocr_es.get('risk_flags') or []:
                                                if rf not in merged_risks:
                                                    merged_risks.append(rf)
                                            es_resolved = {
                                                **ocr_es,
                                                **es_resolved,
                                                'slots': merged_slots,
                                                'bond_lookup': merged_lookup,
                                                'items': merged_items,
                                                'risk_flags': merged_risks,
                                            }
                                            reconcile_ocr_review_flags(engine_out, es_resolved, {})
                                    engine_out['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
                                    complete_ocr_rows(engine_out, es_resolved, previous_flags=previous_flags)
                                    if isinstance(p_meta_repo, dict):
                                        post_flags = list(engine_out.get('review_flags') or [])
                                        p_meta_repo['review_flags'] = post_flags
                                        p_meta_repo['review_status'] = 'flagged' if post_flags else ''
                                        if isinstance(engine_out.get('business_rows'), list):
                                            p_meta_repo['business_rows'] = engine_out['business_rows']
                            else:
                                engine_out, es_resolved = enrich_repo_result_with_fuzzy_entities(
                                    engine_out,
                                    message=eff_msg,
                                    fuzzy_service=biz_es,
                                    previous_collaterals=(prev_state or {}).get('collateral_records'),
                                    prev_deals=prev_deals_snap,
                                    prev_deal_seq=prev_deal_seq_snap,
                                    deal_condition_rule=self._money_deal_rule(eff_msg),
                                )
                            if prev_mq_ledger_snap and isinstance(engine_out.get('state'), dict) and '_repo_mq_ledger' not in engine_out['state']:
                                engine_out['state']['_repo_mq_ledger'] = prev_mq_ledger_snap
                            p_trace_tmp = p_meta_repo.get('parser_trace') if isinstance(p_meta_repo, dict) else None
                            p_flags_tmp = p_meta_repo.get('review_flags') if isinstance(p_meta_repo, dict) else None
                            fast_tmp = bool(p_meta_repo.get('fast_path', True)) if isinstance(p_meta_repo, dict) else (not str(exec_tag).startswith('dify-http:'))
                            if isinstance(engine_out.get('business_rows'), list):
                                b_rows_pre = list(engine_out['business_rows'])
                            else:
                                try:
                                    b_rows_pre = build_repo_business_rows(
                                        engine_out,
                                        message=eff_msg,
                                        parser_trace=p_trace_tmp or {'fast_path': fast_tmp},
                                        review_flags=p_flags_tmp,
                                        es_resolved=es_resolved,
                                    )
                                except TypeError:
                                    b_rows_pre = build_repo_business_rows(
                                        engine_out,
                                        message=eff_msg,
                                        parser_trace=p_trace_tmp or {'fast_path': fast_tmp},
                                        review_flags=p_flags_tmp,
                                    )
                            if not is_replay:
                                build_repo_mq_messages = facade_attr(
                                    'build_repo_mq_messages',
                                    _default_build_repo_mq_messages,
                                )
                                prebuilt_mq_msgs = build_repo_mq_messages(
                                    engine_out,
                                    message=eff_msg,
                                    session_id=session_id,
                                    session_epoch=sess_epoch,
                                    es_resolved=es_resolved,
                                    fuzzy_service=(biz_es if (not remote or has_post_ocr) else None),
                                    workflow_authoritative=remote,
                                    business_rows=b_rows_pre,
                                    deal_condition_rule=self._money_deal_rule(eff_msg),
                                )
                                engine_out['repo_mq_messages'] = [copy.deepcopy(m['payload']) for m in prebuilt_mq_msgs]
                        elapsed_ms = (time.perf_counter() - t0) * 1000.0
                        original_text = payload.get('raw_text')
                        if original_text is None:
                            original_text = payload.get('content')
                        if not isinstance(original_text, str) or original_text.strip() != message.get('raw_text'):
                            original_text = None
                        price_memory = (copy.deepcopy(memories[target_bdate]) if target_bdate in memories
                                        else _restore_money_prices(prev_state or {}, sess['turns']))
                        ui_view = facade_attr('build_money_ui_view', build_money_ui_view)(
                            message, engine_out, elapsed_ms, es_entities=es_resolved,
                            sequence=int(sess.get('total_turns', 0)) + 1, business_rows=b_rows_pre,
                            price_memory=price_memory, original_text=original_text,
                        )

                    self.tester_jobs.phase('business')
                    is_security_blocked = engine_out.get('processing_status') == 'security_blocked'
                    if (not is_security_blocked and not ignored_group
                            and not (domain == 'money_market' and rejected_reference(engine_out))):
                        new_state = engine_out.get('state')
                        hist_item = history_message(message)
                        if domain == 'money_market':
                            states_by_date = sess['states_by_date']
                            histories_by_date = sess['histories_by_date']
                            if new_state is not None:
                                memories[target_bdate] = price_memory
                                states_by_date[target_bdate] = new_state
                                states_by_date.move_to_end(target_bdate)
                            b_hist = list(histories_by_date.get(target_bdate, ()))
                            b_hist.append(hist_item)
                            histories_by_date[target_bdate] = b_hist[-32:]
                            histories_by_date.move_to_end(target_bdate)
                            while len(states_by_date) > 7:
                                old_d, _ = states_by_date.popitem(last=False)
                                histories_by_date.pop(old_d, None)
                                memories.pop(old_d, None)
                            while len(histories_by_date) > 7:
                                histories_by_date.popitem(last=False)
                            # 历史修订只改原日，主视图和后续未引用消息仍从发生日继续。
                            current_day = _scope_date(message)
                            sess['state'] = states_by_date.get(current_day)
                            sess['history'] = list(histories_by_date.get(current_day, ()))
                        else:
                            sess['state'] = new_state
                            sess['history'].append(hist_item)
                            if len(sess['history']) > 32:
                                sess['history'] = sess['history'][-32:]

                    sess['updated_at'] = utc_now_iso()
                    sess['total_turns'] = int(sess.get('total_turns', 0)) + 1
                    turn_no = sess['total_turns']
                    ui_view['turn_no'] = turn_no
                    ui_view['execution_engine'] = exec_tag
                    # 协同 P0-F2: 剥离 state 构造 public_engine 前，为 confirmed 且缺 fields/inquiry_id 的修订项补只读快照
                    public_engine = {k: v for k, v in engine_out.items() if k != 'state'}
                    ma_pub = public_engine.get('message_analysis')
                    revs_pub = ma_pub.get('deal_revisions') if isinstance(ma_pub, dict) else None
                    state_src = engine_out.get('state') if isinstance(engine_out.get('state'), dict) else None
                    if isinstance(revs_pub, list) and state_src:
                        deals_by_id = {
                            str(d.get('deal_id')): d
                            for d in (state_src.get('deals') or ())
                            if isinstance(d, dict) and d.get('deal_id')
                        }
                        if deals_by_id:
                            revs_out = []
                            rev_patched = False
                            for rev_item in revs_pub:
                                if (
                                    isinstance(rev_item, dict)
                                    and rev_item.get('status') == 'confirmed'
                                    and rev_item.get('deal_id')
                                    and str(rev_item['deal_id']) in deals_by_id
                                    and (
                                        not isinstance(rev_item.get('fields'), dict)
                                        or ('inquiry_id' not in rev_item and deals_by_id[str(rev_item['deal_id'])].get('inquiry_id') is not None)
                                    )
                                ):
                                    d_match = deals_by_id[str(rev_item['deal_id'])]
                                    rev_copy = copy.deepcopy(rev_item)
                                    if not isinstance(rev_copy.get('fields'), dict) and isinstance(d_match.get('fields'), dict):
                                        rev_copy['fields'] = copy.deepcopy(d_match['fields'])
                                    if 'inquiry_id' not in rev_copy and d_match.get('inquiry_id') is not None:
                                        rev_copy['inquiry_id'] = d_match.get('inquiry_id')
                                    revs_out.append(rev_copy)
                                    rev_patched = True
                                else:
                                    revs_out.append(rev_item)
                            if rev_patched:
                                public_engine['message_analysis'] = {**ma_pub, 'deal_revisions': revs_out}
                    sess_epoch = sess.get('session_epoch') or ''
                    p_meta = getattr(self._tls, 'last_parser_meta', None)
                    self._tls.last_parser_meta = None

                    p_trace = p_meta.get('parser_trace') if isinstance(p_meta, dict) else None
                    p_flags = p_meta.get('review_flags') if isinstance(p_meta, dict) else None
                    if es_resolved.get('risk_flags'):
                        p_flags = list(p_flags or [])
                        p_flags.extend(f for f in es_resolved['risk_flags'] if f not in p_flags)
                    p_rev_status = str(p_meta.get('review_status') or '') if isinstance(p_meta, dict) else ''
                    if isinstance(p_meta, dict):
                        fast_flag = bool(p_meta.get('fast_path', True))
                    else:
                        fast_flag = not str(exec_tag).startswith('dify-http:')

                    route_dec_obj = message.get('route_decision') if isinstance(message.get('route_decision'), dict) else {
                        'target_parser': DOMAIN_TO_PARSER[domain],
                        'domain': domain,
                        'matched_layer': 'L7_DEFAULT',
                        'reason': f'分发至 {DOMAIN_TO_PARSER[domain]}',
                        'collector_id': str(message.get('collector_id') or 'direct'),
                        'confidence': 1.0,
                        'signals': [],
                    }
                    if isinstance(p_trace, dict) and 'route_decision' not in p_trace:
                        p_trace = {**p_trace, 'route_decision': route_dec_obj}

                    if b_rows_pre is not None:
                        b_rows = b_rows_pre
                    elif isinstance(p_meta, dict) and p_meta.get('business_rows') is not None:
                        b_rows = list(p_meta['business_rows'])
                    elif domain == 'spot_bond':
                        try:
                            b_rows = build_bond_business_rows(
                                engine_out,
                                message=eff_msg,
                                parser_trace=p_trace or {'fast_path': fast_flag},
                                review_flags=p_flags,
                                fuzzy_service=biz_es,
                                es_resolved=es_resolved,
                            )
                        except TypeError:
                            b_rows = build_bond_business_rows(
                                engine_out,
                                message=eff_msg,
                                parser_trace=p_trace or {'fast_path': fast_flag},
                                review_flags=p_flags,
                                fuzzy_service=biz_es,
                            )
                    else:
                        try:
                            b_rows = build_repo_business_rows(
                                engine_out,
                                message=eff_msg,
                                parser_trace=p_trace or {'fast_path': fast_flag},
                                review_flags=p_flags,
                                es_resolved=es_resolved,
                            )
                        except TypeError:
                            b_rows = build_repo_business_rows(
                                engine_out,
                                message=eff_msg,
                                parser_trace=p_trace or {'fast_path': fast_flag},
                                review_flags=p_flags,
                            )

                    route_payloads = (
                        []
                        if is_replay or ignored_group
                        else self.pusher.build_route_payloads(
                            domain,
                            session_id,
                            message,
                            engine_out,
                            ui_view,
                            session_epoch=sess_epoch or None,
                        )
                    )

                    transactional_mq = self.db_store is not None and isinstance(self.mq_publisher, MqQueuePublisher)
                    self.tester_jobs.phase('mq')
                    mq_rec = None
                    if not is_replay and self.mq_publisher is not None and not is_security_blocked and not ignored_group:
                        mq_rec = self.mq_publisher.stage_parsed_turn(
                            domain=domain,
                            session_id=session_id,
                            session_epoch=sess_epoch,
                            turn_no=turn_no,
                            message=message,
                            engine_result=engine_out,
                            business_rows=b_rows,
                            fast_path=fast_flag,
                            risk_flags=list(p_flags or []),
                            execution_engine=exec_tag,
                            collector_id=str(route_dec_obj.get('collector_id') or message.get('collector_id') or ''),
                            route_decision=route_dec_obj,
                            **({'draft_only': True} if transactional_mq else {}),
                        )
                    mq_args = dict(domain=domain, session_id=session_id, session_epoch=sess_epoch,
                                   turn_no=turn_no, mq_messages=prebuilt_mq_msgs)
                    mq_drafts = []
                    raw_drafts = []
                    inserted_mq = set()
                    if transactional_mq:
                        mq_drafts = self.mq_publisher.enqueue_prebuilt_messages(**mq_args, draft_only=True)
                        if raw_mq_request is not None and (sync_claim is None or manual_event):
                            # 直接解析在本轮事务中一并落原始消息。同步采集已先行登记，
                            # 异步队列恢复时则用原采集报文补齐缺失的草稿。
                            raw_input, raw_epoch, raw_seq = raw_mq_request
                            raw_item = build_repo_raw_message_mq_item(
                                raw_input, session_id=session_id, session_epoch=raw_epoch,
                                message_seq_default=raw_seq,
                            )
                            if raw_item is not None:
                                raw_drafts = self.mq_publisher.enqueue_prebuilt_messages(
                                    domain=domain, session_id=session_id, session_epoch=raw_epoch,
                                    turn_no=raw_seq, mq_messages=[raw_item], draft_only=True,
                                )
                    if self.db_store is not None:
                        try:
                            occ_ms = int((message.get('im') or {}).get('time_ms') or _instant(message).timestamp() * 1000)
                        except Exception:
                            occ_ms = epoch_ms_now()
                        outbox_drafts = [
                            {
                                'delivery_id': p_obj['delivery_id'],
                                'route': r_name,
                                'route_cn': p_obj.get('route_cn', r_name),
                                'target_url': self.pusher._resolve_route_url(r_name) or '',
                                'payload': p_obj,
                                'status': 'pending' if self.pusher._resolve_route_url(r_name) else 'recorded_dry_run',
                                'attempts': 0,
                                'max_attempts': self.pusher.max_attempts,
                                'pushed_at': p_obj.get('pushed_at') or sess['updated_at'],
                            }
                            for r_name, p_obj in route_payloads
                        ]
                        self.tester_jobs.phase('database')
                        inserted_mq = self.db_store.record_turn_and_outbox(
                            queue_claim=queue_claim,
                            sync_claim=sync_claim,
                            check_head=True,
                            mq_drafts=[*raw_drafts, *mq_drafts, *([mq_rec] if transactional_mq and mq_rec else [])],
                            domain=domain,
                            session_id=session_id,
                            our_party=sess['our_party'],
                            counterparty=sess['counterparty'],
                            session_epoch=sess_epoch,
                            total_turns=turn_no,
                            state=sess['state'],
                            history=sess['history'],
                            states_by_date=sess['states_by_date'],
                            histories_by_date=sess['histories_by_date'],
                            created_at=sess['created_at'],
                            updated_at=sess['updated_at'],
                            turn_no=turn_no,
                            execution_engine=exec_tag,
                            message=self.tester_jobs.for_storage(message),
                            ui_view=ui_view,
                            # 保存本轮实际展示的业务快照，避免重启后以另一版代码重算或丢失复核标签。
                            engine_result={**public_engine, 'business_rows': b_rows},
                            occurred_at_ms=occ_ms,
                            outbox_drafts=outbox_drafts,
                            images=image_meta,
                            parser_trace=p_trace,
                            review_flags=p_flags,
                            review_status=p_rev_status,
                        )

                    parser_digest = {
                        'service': 'bond_parser' if domain == 'spot_bond' else 'repo_parser',
                        'target_parser': DOMAIN_TO_PARSER[domain],
                        'driver': str((p_trace or {}).get('driver') or exec_tag.split(':', 1)[0]),
                        'fast_path': fast_flag,
                        'fast_path_label': '纯规则直出' if fast_flag else '大模型辅助',
                        'risk_flags': list(p_flags or []),
                        'review_status': p_rev_status,
                        'route_decision': route_dec_obj,
                    }

                    turn_record = {
                        'turn_no': turn_no,
                        'domain': domain,
                        'target_parser': DOMAIN_TO_PARSER[domain],
                        'route_decision': route_dec_obj,
                        'session_id': session_id,
                        'session_epoch': sess_epoch,
                        'execution_engine': exec_tag,
                        'workflow_id': (p_trace or {}).get('workflow_id') or '',
                        'workflow_run_id': (p_trace or {}).get('workflow_run_id') or '',
                        'workflow_attempts': (p_trace or {}).get('workflow_attempts') or [],
                        'used_llm': not fast_flag,
                        'message': message,
                        'ui_view': ui_view,
                        'business_rows': b_rows,
                        'downstream_deliveries': [],
                        'mq_deliveries': list(raw_mq_deliveries),
                        'engine_result': public_engine,
                        'parser': parser_digest,
                        'risk_flags': list(p_flags or []),
                        'mq_event_id': mq_rec['event_id'] if mq_rec else '',
                    }
                    sess['turns'].append(turn_record)
                    if image_meta:
                        sess.setdefault('_image_inputs', {})[message['message_id']] = image_meta
                    if len(sess['turns']) > self._max_turns_per_session:
                        for old in sess['turns'][:-self._max_turns_per_session]:
                            sess.get('_image_inputs', {}).pop(old['message']['message_id'], None)
                        del sess['turns'][:-self._max_turns_per_session]
                    live_session.update(sess)
                    summary_snap = self._make_session_summary(live_session)
                    detail_snap = self._make_session_detail(live_session)
                    with self._registry_lock:
                        live_session['_summary_snapshot'] = summary_snap
                        live_session['_detail_snapshot'] = detail_snap
                    if sync_claim and self.db_store is None:
                        self._remember_sync(sync_claim, domain, session_id, payload.get('time') or 0)
                finally:
                    es_stack.close()
                    with self._metrics_lock:
                        self._active_sessions -= 1
                        self._total_parsed += 1

        # PERF-P0-3: 状态提交后立即释放 live_session['lock']，下游 HTTP 推送、MQ 外发与磁盘日志在锁外完成。
        if is_replay:
            return turn_record

        def _emit_raw_after_commit():
            # 本轮已提交，原始消息外发异常只留痕，由 Outbox 补投，不影响已落库的解析结果。
            if raw_mq_request is None:
                return list(raw_mq_deliveries)
            try:
                return self.emit_repo_raw_message_once(
                    raw_mq_request[0],
                    session_id=session_id,
                    session_epoch=raw_mq_request[1],
                    seq_hint=raw_mq_request[2],
                )
            except Exception:
                self.logger.exception('[MQ] raw message emit failed after commit session=%s',
                                      hashlib.sha256(session_id.encode()).hexdigest()[:16])
                return []

        if not transactional_mq:
            # 无事务 Outbox：原始消息先于业务 MQ 外发。
            raw_mq_deliveries = _emit_raw_after_commit()
            turn_record['mq_deliveries'] = list(raw_mq_deliveries)
        self.tester_jobs.phase('delivery')
        deliveries = self.pusher.push_for_message(
            domain,
            session_id,
            message,
            engine_out,
            ui_view,
            session_epoch=sess_epoch or None,
            turn_no=turn_no,
            route_payloads=route_payloads,
            persisted=self.db_store is not None,
        )
        turn_record['downstream_deliveries'] = list(deliveries)
        self.tester_jobs.phase('mq')
        if transactional_mq:
            if raw_drafts:
                raw_mq_deliveries = self.mq_publisher.publish_committed_messages(
                    [r for r in raw_drafts if r['mq_message_id'] in inserted_mq], inserted_mq,
                )
            business_mq = self.mq_publisher.publish_committed_messages(mq_drafts, inserted_mq)
        else:
            business_mq = self.mq_publisher.enqueue_prebuilt_messages(**mq_args)
        turn_record['mq_deliveries'] = [*raw_mq_deliveries, *business_mq]

        if self.journal_path is not None:
            with self._journal_lock:
                self.journal_path.parent.mkdir(parents=True, exist_ok=True)
                with self.journal_path.open('a', encoding='utf-8') as jf:
                    jf.write(json.dumps({
                        'ts': utc_now_iso(),
                        'domain': domain,
                        'session_id': session_id,
                        'turn_no': turn_no,
                        'execution_engine': exec_tag,
                        'message': message,
                        'ui_view': ui_view,
                        'deliveries': [{'route': d['route'], 'status': d['status'], 'delivery_id': d['delivery_id']} for d in deliveries],
                    }, ensure_ascii=False) + '\n')

        self.logger.info(
            '[PARSE] domain=%s engine=%s session=%s turn=%d message_id=%s intent=%r inquiry_id=%s deliveries=%d elapsed_ms=%.2f',
            domain,
            exec_tag,
            session_id,
            turn_no,
            message['message_id'],
            ui_view['intent_cn'],
            ui_view['inquiry_id'] or '-',
            len(deliveries),
            elapsed_ms,
        )
        return turn_record

    def _verify_attachments_list(self, attachments: list[dict]) -> tuple[list[dict], list[dict]]:
        """逐个严格校验附件完整性（sha256、字节大小、磁盘实体非空），返回 (verified_records, failed_files)。"""
        verified_records: list[dict] = []
        failed_files: list[dict] = []
        for idx, att in enumerate(attachments):
            if not isinstance(att, dict):
                continue
            fid = str(att.get('file_id') or '')
            if self.media_store is None:
                failed_files.append({
                    'index': idx,
                    'type': str(att.get('type') or 'file'),
                    'file_id': fid,
                    'name': str(att.get('name') or ''),
                    'reason': 'MEDIA_STORE_UNAVAILABLE',
                    'corrupted_purged': False,
                })
                continue
            ver = self.media_store.verify(fid)
            if not ver.get('ok'):
                failed_files.append({
                    'index': idx,
                    'type': str(att.get('type') or 'file'),
                    'file_id': fid,
                    'name': str(att.get('name') or ''),
                    'reason': str(ver.get('reason') or 'FILE_VERIFY_FAILED'),
                    'corrupted_purged': bool(ver.get('corrupted_purged', False)),
                    'purge_failed': bool(ver.get('purge_failed', False)),
                })
            else:
                verified_records.append(ver)
        return verified_records, failed_files

    def _materialize_attachments(self, payload: dict) -> dict:
        """消费时按 file_id 严格校验并加载附件，确保文件与消息同时完整送达 msg_parser。

        - 默认开启 IM_ATOMIC_FILE_CHECK=1：任何附件缺失或 sha256/大小校验失败即触发原子退回，
          清理损坏文件并抛 ImAttachmentRollbackError，msg_parser 绝不执行；
        - 校验通过时：图片同步注入 original_images，所有附件完整字节+元数据同步注入 verified_files。
        """
        out = dict(payload)
        atts: list[dict] = []
        images: list[dict] = []
        verified_files: list[dict] = []
        failed_files: list[dict] = []
        raw_atts = [a for a in (payload.get('attachments') or []) if isinstance(a, dict)]
        for idx, att in enumerate(raw_atts):
            item = dict(att)
            fid = item.get('file_id')
            ver = self.media_store.verify(fid) if self.media_store is not None else {'ok': False, 'reason': 'MEDIA_STORE_UNAVAILABLE'}
            if ver.get('ok'):
                meta = ver['meta']
                raw = ver['bytes']
                item['status'] = 'available'
                item['verified'] = True
                item['sha256'] = ver['sha256']
                item['mime'] = meta.get('mime') or item.get('mime') or ''
                item['size'] = ver['size']
                item['name'] = item.get('name') or meta.get('name') or ''
                verified_files.append({
                    'file_id': ver['file_id'],
                    'sha256': ver['sha256'],
                    'type': item.get('type') or meta.get('type') or 'file',
                    'name': item['name'],
                    'mime': item['mime'],
                    'size_bytes': ver['size'],
                    'storage_path': meta.get('storage_path') or '',
                    'bytes': raw,
                })
                if item.get('type') == 'image':
                    images.append({
                        'status': 'available',
                        'data_base64': base64.b64encode(raw).decode('ascii'),
                        'sha256': ver['sha256'],
                        'size_bytes': ver['size'],
                        'media_type': item['mime'],
                    })
            else:
                failed_files.append({
                    'index': idx,
                    'type': str(item.get('type') or 'file'),
                    'file_id': str(fid or ''),
                    'name': str(item.get('name') or ''),
                    'reason': str(ver.get('reason') or 'FILE_NOT_UPLOADED'),
                    'corrupted_purged': bool(ver.get('corrupted_purged', False)),
                    'purge_failed': bool(ver.get('purge_failed', False)),
                })
                item['status'] = 'missing'
                item['verified'] = False
                if item.get('type') == 'image':
                    images.append({'status': 'missing_original', 'reason': str(ver.get('reason') or 'file_not_uploaded').lower()})
            atts.append(item)
        if failed_files and self.im_atomic_file_check:
            im_meta = payload.get('im') if isinstance(payload.get('im'), dict) else {}
            raise ImAttachmentRollbackError(
                failed_files,
                message_id=str(im_meta.get('message_id') or payload.get('message_id') or ''),
                session_id=str(payload.get('session_id') or payload.get('conversation_id') or ''),
                domain=str(payload.get('domain') or ''),
                time_ms=int(im_meta.get('time_ms') or 0),
                message_seq=int(im_meta.get('message_seq') or payload.get('source_sequence') or 0),
            )
        out['attachments'] = atts
        if images:
            out['original_images'] = images
        if verified_files:
            out['verified_files'] = verified_files
        return out

    def _annotate_im_message(self, sess: dict, message: dict, engine_out: dict) -> None:
        """外部 IM 消息：迟到标记（MESSAGE_OUT_OF_ORDER）与不支持附件的 notice（ATTACHMENT_NOT_PARSED）。"""
        im = message.get('im') if isinstance(message.get('im'), dict) else None
        if im is None:
            return
        mid = str(message.get('message_id') or '')
        key = (int(im.get('time_ms') or 0), int(im.get('message_seq') or 0))
        last = sess.get('im_last_order')
        if last is not None and tuple(last) > key:
            engine_out.setdefault('issues', []).append({
                'code': 'MESSAGE_OUT_OF_ORDER',
                'message_id': mid,
                'detail': {'time_ms': key[0], 'message_seq': key[1], 'last_time_ms': last[0], 'last_message_seq': last[1]},
            })
        else:
            sess['im_last_order'] = key
        unparsed = [a for a in (message.get('attachments') or []) if a.get('type') != 'image']
        if unparsed:
            ma = engine_out.setdefault('message_analysis', {})
            notices = ma.setdefault('notices', [])
            notices.append({
                'message_id': mid,
                'code': 'ATTACHMENT_NOT_PARSED',
                'types': sorted({str(a.get('type')) for a in unparsed}),
                'file_ids': [a.get('file_id') for a in unparsed],
            })

    def _effective_spot_vision(self, message: dict, avail_images: list[dict] | None, using_dify: bool) -> str | None:
        """现券视觉开关。请求 vision 优先，其次 SPOT_VISION。非图片消息返回 None（不写入消息）。

        - off：不上传原图、不进 OCR；
        - on/auto + Dify：上传可用原图进 OCR；
        - 本地 DSL 没有视觉模型：有原图字节但没有现成转录时按 off 处理（记 IMAGE_SKIPPED，不报错）。
        """
        is_image = message.get('content_type') in ('image', 'mixed') or bool(
            re.search(r'\[/pic/[^\]]+\]', str(message.get('raw_text') or ''), re.I)
        )
        requested = str(message.get('vision') or '').strip().lower() or facade_attr('spot_vision_setting', spot_vision_setting)()
        if requested not in ('on', 'off', 'auto'):
            requested = 'auto'
        if not is_image and 'vision' not in message:
            return None
        if requested == 'off':
            return 'off'
        if not using_dify and avail_images and not str(message.get('ocr_output') or '').strip():
            return 'off'
        return requested

    def _build_reply_context(self, domain: str, session_id: str, sess: dict, message: dict) -> dict | None:
        """被引消息在本会话已识别出的行情/询价/成交（内存轮次优先，其次数据库），压缩后随 message_json 送入 Dify。"""
        rr = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
        snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else {}
        ref = str(message.get('reply_to_message_id') or rr.get('message_id') or snap.get('message_id') or '').strip()
        if not ref or ref == message.get('message_id'):
            return None
        record = None
        for turn in reversed(sess.get('turns') or []):
            if str((turn.get('message') or {}).get('message_id') or '') == ref:
                record = {
                    'source': 'session',
                    'raw_text': (turn.get('message') or {}).get('raw_text') or '',
                    'message_direction': (turn.get('message') or {}).get('message_direction'),
                    'engine_result': turn.get('engine_result') or {},
                }
                break
        if record is None and self.db_store is not None:
            try:
                loaded = self.db_store.load_message_record(domain, session_id, sess.get('session_epoch') or '', ref)
            except Exception:
                loaded = None
            if loaded is not None:
                record = {'source': 'database', **loaded}
        if record is None:
            return None
        eng = record.get('engine_result') if isinstance(record.get('engine_result'), dict) else {}
        analysis = eng.get('message_analysis') if isinstance(eng.get('message_analysis'), dict) else {}
        target_ids = set(analysis.get('target_inquiry_ids') or [])
        all_inqs = {
            x.get('inquiry_id'): x for x in [*(eng.get('current_results') or []), *(eng.get('final_results') or [])]
            if isinstance(x, dict) and x.get('inquiry_id')
        }

        def _slim_fields(item: dict, keys: tuple[str, ...]) -> dict:
            f = item.get('fields') if isinstance(item.get('fields'), dict) else {}
            return {k: f.get(k) for k in keys if f.get(k) is not None}

        quotes = [
            {'quote_id': q.get('quote_id'), **_slim_fields(q, ('bond_code', 'bond_name', 'quote_side', 'bid_yield_pct', 'ofr_yield_pct', 'bid_volume_wan', 'ofr_volume_wan'))}
            for q in (eng.get('quote_results') or []) if isinstance(q, dict)
        ][:20]
        inquiries = [
            {'inquiry_id': iid, 'status': all_inqs[iid].get('status'), **_slim_fields(all_inqs[iid], ('bond_code', 'bond_name', 'our_direction', 'yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan'))}
            for iid in target_ids if iid in all_inqs
        ][:20]
        deals = [
            {'deal_id': d.get('deal_id'), 'inquiry_id': d.get('inquiry_id'), 'status': d.get('status'), **_slim_fields(d, ('bond_code', 'bond_name', 'yield_pct', 'volume_wan', 'our_direction'))}
            for d in (eng.get('deal_results') or []) if isinstance(d, dict)
        ][:10]
        return {
            'message_id': ref,
            'source': record['source'],
            'message_direction': record.get('message_direction'),
            'raw_text': str(record.get('raw_text') or '')[:2000],
            'quotes': quotes,
            'inquiries': inquiries,
            'deals': deals,
        }

    def parse_batch(self, messages: list[dict], *, default_domain: str = 'spot_bond', default_session_id: str | None = None, reset_before: bool = False) -> dict:
        """批量顺序/多会话导入解析：复用长生命周期全局会话调度器，跨会话并发、同会话严格 FIFO 串行！"""
        if not isinstance(messages, list) or not messages:
            raise ValueError('BATCH_MESSAGES_EMPTY')
        prepared = []
        touched_sessions = set()
        imported_ids = {}
        for idx, item in enumerate(messages, 1):
            if not isinstance(item, dict):
                raise ValueError(f'INVALID_MESSAGE_AT_{idx}')
            merged = dict(item)
            merged.setdefault('domain', default_domain)
            if default_session_id and not merged.get('session_id') and not merged.get('conversation_id'):
                merged['session_id'] = default_session_id
            dom, sid, norm_msg = self.normalize_inbound_message(merged)
            merged['domain'] = dom
            merged['session_id'] = sid
            if isinstance(norm_msg, dict):
                if norm_msg.get('source_account_id') is not None:
                    merged['source_account_id'] = norm_msg['source_account_id']
                if norm_msg.get('conversation_id') is not None:
                    merged['conversation_id'] = norm_msg['conversation_id']
            if merged.get('legacy_batch_import'):
                seq = merged.get('source_sequence')
                if type(seq) is not int or (dom, sid, seq) in imported_ids:
                    raise ValueError('BATCH_SEQUENCE_INVALID')
                ref = merged.pop('reply_source_sequence', None)
                if ref is not None:
                    if type(ref) is not int or (dom, sid, ref) not in imported_ids:
                        raise ValueError('BATCH_REPLY_INVALID')
                    merged['reply_to_message_id'] = imported_ids[dom, sid, ref]
                merged['message_id'] = 'import-' + uuid.uuid4().hex
                imported_ids[dom, sid, seq] = merged['message_id']
            touched_sessions.add((dom, sid))
            prepared.append(merged)

        if reset_before:
            for dom, sid in touched_sessions:
                self.reset_session(dom, sid)

        t0 = time.perf_counter()
        outputs = self._dispatcher.run_batch(
            prepared,
            session_key_fn=lambda m: f"{m['domain']}::{m['session_id']}",
        )
        audit = self._dispatcher.stats()
        elapsed_s = round(time.perf_counter() - t0, 3)
        results = [o['result'] for o in outputs]
        return {
            'total_messages': len(results),
            'total_sessions': len(touched_sessions),
            'elapsed_seconds': elapsed_s,
            'concurrency_audit': {
                'max_workers': audit['max_workers'],
                'peak_parallel_sessions': audit['peak_parallel_sessions'],
                'max_intra_session_concurrency': audit['max_intra_session_concurrency'],
                'intra_session_violations': audit['intra_session_violations'],
            },
            'results': results,
        }
