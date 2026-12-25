"""SessionEngineHub 多渠道消息接入（IM/企点/Webhook/采集端）与异步队列消费。"""

from __future__ import annotations

import base64
from contextlib import contextmanager
from datetime import datetime, timedelta
import hashlib
import json
import re
import threading
import time
import uuid

from huaxia.context_client import DIFY_QUOTA_EXHAUSTED, is_dify_quota_exhausted
from huaxia.context_engine import _instant, validate_deal_condition_rule
from huaxia.identity import DEFAULT_OWN_IDENTITY_PROFILE, resolve_sender_party
from huaxia.im_protocol import (
    ImEventError,
    build_dispatch_payload,
    build_repo_raw_event,
    event_digest,
    legacy_event,
    legacy_scope,
    normalize_event,
    parse_time_ms,
    repair_digest,
)
from huaxia.integrations import PARSE_LEASE_SECONDS, maintain_parse_lease, verify_webhook_signature
from huaxia.media_store import FileUploadError, parse_upload
from huaxia.msg_receiver.common import ImAttachmentRollbackError, utc_now_iso
from huaxia.parser_router import DOMAIN_TO_PARSER, RouteDecision
from huaxia.persistence import (
    BatchIdConflictError,
    MessageIdConflictError,
    StorageConflictError,
    compute_immutable_message_sha256,
    epoch_ms_now,
    legacy_message_digests,
)
from huaxia.repo_parser.mq_format import build_repo_raw_message_mq_item
from huaxia.session_dispatcher import build_session_pair_id


class SessionHubIngestMixin:
    """IM 单条事件、文件上传、企点批次、Webhook 与采集端入站受理及后台异步消费。"""

    @contextmanager
    def _hold_sync_key_lock(self, key: str):
        """按消息键引用计数加锁（PERF-P1-5），避免固定分片哈希碰撞引起的假串行化。"""
        with self._sync_key_locks_guard:
            entry = self._sync_key_locks.get(key)
            if entry is None:
                entry = [threading.Lock(), 0]
                self._sync_key_locks[key] = entry
            entry[1] += 1
            key_lock = entry[0]
        try:
            with key_lock:
                yield
        finally:
            with self._sync_key_locks_guard:
                entry[1] -= 1
                if entry[1] <= 0 and self._sync_key_locks.get(key) is entry:
                    self._sync_key_locks.pop(key, None)

    def emit_repo_raw_message_once(
        self,
        raw_input: dict,
        *,
        session_id: str,
        session_epoch: str = '',
        seq_hint: int = 1,
    ) -> list[dict]:
        """向 `huaxia.repo.message` 即收即写采集端原始消息与引用段：
        - 心跳/通知/请求自动忽略；
        - 同一会话内同一 `message_id` 只下发一次；
        - 附件只保留 `file_id`，绝不下发文件字节；无业务对象同样下发。
        """
        item = build_repo_raw_message_mq_item(
            raw_input,
            session_id=session_id,
            session_epoch=session_epoch,
            message_seq_default=seq_hint,
        )
        if item is None:
            return []
        mid = str(item.get('message_id') or '').strip()
        dedup_key = (str(session_id), mid)
        with self._repo_raw_msg_cond:
            while dedup_key in self._repo_raw_msg_inflight:
                self._repo_raw_msg_cond.wait()
            if dedup_key in self._repo_raw_msg_emitted:
                return []
            self._repo_raw_msg_inflight.add(dedup_key)

        try:
            has_transport = bool(
                getattr(self.mq_publisher, 'kafka_producer', None) is not None
                or callable(getattr(self.mq_publisher, 'transport', None))
            )
            if self.db_store is not None and hasattr(self.db_store, 'find_repo_raw_message_outbox'):
                existing_raw = self.db_store.find_repo_raw_message_outbox(str(session_id), mid)
                if existing_raw is not None:
                    ex_st = str(existing_raw.get('status') or '')
                    if ex_st == 'published' or (not has_transport and ex_st in ('staged', 'pending')):
                        with self._repo_raw_msg_cond:
                            self._put_lru(self._repo_raw_msg_emitted, dedup_key, True, 20_000)
                        return []
                    if ex_st in ('pending', 'staged', 'retry_pending') and has_transport and hasattr(self.mq_publisher, 'publish_existing_record'):
                        retried = self.mq_publisher.publish_existing_record(existing_raw)
                        with self._repo_raw_msg_cond:
                            self._put_lru(self._repo_raw_msg_emitted, dedup_key, True, 20_000)
                        return [retried]
                    with self._repo_raw_msg_cond:
                        self._put_lru(self._repo_raw_msg_emitted, dedup_key, True, 20_000)
                    return []

            recs = self.mq_publisher.enqueue_prebuilt_messages(
                domain='money_market',
                session_id=session_id,
                session_epoch=session_epoch,
                turn_no=max(1, int(seq_hint)),
                mq_messages=[item],
            )
            # 仅在成功落入持久 Outbox（或无 DB 模式下成功投递/暂存）后才登记内存去重，异常绝不污染去重表
            can_mark_emitted = bool(
                self.db_store is not None
                or not has_transport
                or (recs and str(recs[0].get('status') or '') == 'published')
            )
            if can_mark_emitted:
                with self._repo_raw_msg_cond:
                    self._put_lru(self._repo_raw_msg_emitted, dedup_key, True, 20_000)
            return recs
        finally:
            with self._repo_raw_msg_cond:
                self._repo_raw_msg_inflight.discard(dedup_key)
                self._repo_raw_msg_cond.notify_all()

    def _prepare_ingress_media(self, event, ev):
        """外部采集端可同时传文件编号和原件，存储与幂等只认经核验的内容摘要。"""
        if not ev['attachments'] or not isinstance(event.get('message'), list):
            return
        media = (seg.get('data') or {} for seg in event['message']
                 if seg['type'].strip().lower() in ('image', 'record', 'video', 'file'))
        for att, data in zip(ev['attachments'], media, strict=True):
            if 'data_base64' not in data:
                continue
            encoded = data['data_base64']
            if not isinstance(encoded, str) or not encoded.strip():
                raise FileUploadError('FILE_BASE64_INVALID')
            if len(encoded) > 4 * ((self.media_store.max_bytes + 2) // 3):
                raise FileUploadError('FILE_TOO_LARGE', 413)
            try:
                raw = base64.b64decode(encoded.strip(), validate=True)
            except ValueError:
                raise FileUploadError('FILE_BASE64_INVALID') from None
            expected = {att['file_id']} if att['file_id'] else set()
            for key in ('sha256', 'file_id'):
                ref = str(data.get(key) or '').strip().lower()
                digest = ref.removeprefix('sha256:')
                if re.fullmatch('[0-9a-f]{64}', digest):
                    expected.add(digest)
                elif ref and (key == 'sha256' or ref.startswith('sha256:')):
                    raise FileUploadError('FILE_SHA256_INVALID')
            if len(expected) > 1:
                raise FileUploadError('FILE_SHA256_MISMATCH')
            params = {'type': [att['type']], 'name': [att['name']], 'sha256': [next(iter(expected), '')],
                      'self_id': [ev['self_id']], 'message_id': [ev['message_id']]}
            if data.get('size') is not None:
                params['size'] = [str(data['size'])]
            saved = self.media_store.save(parse_upload('application/octet-stream', raw, params))
            # 原始 MQ 的 file_id 仍从 event 取采集端自有编号，不能回传文件字节。
            att['file_id'] = saved['file_id']
        ev['immutable_sha256'] = event_digest(ev)

    def _existing_ingress(self, body, ev, *, ordered=False):
        """兼容端补齐序号时仍核对原受理内容，路由和展示名不参与身份判定。"""
        sid, key = legacy_scope(body, ev)
        if self.db_store is not None:
            prior = self.db_store.find_ingress_receipt(key, sid, ev['message_id'],
                                                        native_key=ev['internal_message_id'])
        else:
            with self._repo_raw_msg_lock:
                prior = self._sync_receipts.get(key) or self._sync_receipts.get(ev['internal_message_id'])
        if not prior:
            return None
        if 'legacy_turn' in prior:
            # 旧版同步服务未登记收件号，但已提交的解析轮次不得被同号请求覆盖。
            old = prior['legacy_turn']
            # 旧版逐个取出非空 text 段后用换行拼接。新消息只走标准协议的拼接口径。
            parts = body.get('message')
            stored_text = ev['raw_text']
            if isinstance(parts, list):
                texts = [str((part.get('data') or {}).get('text') or '') for part in parts
                         if part['type'].strip().lower() == 'text']
                stored_text = '\n'.join(filter(None, texts)).strip() or stored_text
            matches = (
                old.get('raw_text') == stored_text
                and old.get('message_direction') == ev['direction']
                and str(old.get('sender_id')) == ev['user_id']
                and str(old.get('source_account_id')) == ev['self_id']
                and (old.get('reply_to_message_id') or '') == (ev.get('reply') or {}).get('id', '')
                and (body.get('time') is None or old.get('send_time_ms') == ev['time_ms'])
                and (ev['direction'] != 'sent' or old.get('counterparty_name') == ev['peer_id'])
            )
        elif 'legacy_raw' in prior:
            # 老版本 parse=0 可能只有原始 MQ。仅回查已保存的业务字段。
            raw = prior['legacy_raw']
            parts = raw.get('message') or []
            text = ''.join(str(p['data'].get('text') or '') for p in parts if p['type'] == 'text').strip()
            files = [(p['type'], p['data'].get('file_id')) for p in parts
                     if p['type'] in ('file', 'image', 'record', 'video')]
            reply = next((p['data'].get('id') for p in parts if p['type'] == 'reply'), None)
            matches = (
                text == ev['raw_text'] and reply == (ev.get('reply') or {}).get('id')
                and files == [(a['type'], a['file_id'] or a['ref']) for a in ev['attachments']]
                and all(str(raw.get(k)) == ev[k] for k in ('self_id', 'post_type', 'message_type', 'user_id'))
                and (body.get('time') is None or parse_time_ms(raw.get('time')) == ev['time_ms'])
            )
        elif prior.get('batch_id') == 'legacy-sync':
            stamp = ev['time_ms'] if prior['occurred_at_ms'] else 0
            matches = event_digest(ev, sequence=0, time_ms=stamp) == prior['immutable_sha256']
        else:
            sequence = ev['message_seq'] if ordered else prior['source_sequence']
            matches = event_digest(ev, sequence=sequence) == prior['immutable_sha256']
            if prior.get('status') == 'awaiting_file' and not matches:
                guard = prior.get('repair')
                if guard:
                    matches = repair_digest(ev, guard['missing'], sequence) == guard['digest']
                else:
                    # 老库没有缺件位置。仅当所有文件都待补，才可重建原摘要核对正文和顺序。
                    old_files = prior.get('required_file_ids') or []
                    if old_files and len(old_files) == len(ev['attachments']):
                        restored = [{**item, 'file_id': fid} for item, fid in zip(ev['attachments'], old_files)]
                        matches = event_digest({**ev, 'attachments': restored}, sequence=sequence) == prior['immutable_sha256']
        if not matches:
            raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
        return prior

    def _remember_sync(self, claim, domain, sid, stamp, *, status='processed', parse=True, source_id='legacy'):
        with self._repo_raw_msg_lock:
            self._put_lru(self._sync_receipts, claim[0], {
                'batch_id': 'legacy-sync', 'domain': domain, 'immutable_sha256': claim[1],
                'session_id': sid, 'occurred_at_ms': stamp, 'status': status, 'parse': parse, 'source_id': source_id,
            }, 20_000)

    def receive_collector_raw_message(
        self,
        body: dict,
        *,
        authed_source_id: str | None = None,
        parse: bool = True,
        manual_simulation: bool = False,
    ) -> tuple[int, dict]:
        """无序号的同步兼容入口。沿用原会话号、返回格式及资金原始流水先行约定。"""
        if not isinstance(body, dict):
            return 422, {'error': 'MESSAGE_OBJECT_REQUIRED'}
        if body.get('post_type') in ('meta_event', 'heartbeat', 'lifecycle', 'notice', 'request'):
            return 200, {'accepted': True, 'ignored': True, 'post_type': body['post_type']}
        own_id = self.active_identity_snapshot()
        event = legacy_event(body, epoch_ms_now(), identity_profile=own_id)
        ev = normalize_event(event, identity_profile=own_id)
        if authed_source_id and ev.get('collector_id') and authed_source_id != ev['collector_id']:
            raise PermissionError('COLLECTOR_ID_MISMATCH')
        self._prepare_ingress_media(event, ev)
        sid, key = legacy_scope(body, ev)
        if len(sid) > 180:
            return 422, {'error': 'SESSION_ID_INVALID'}
        with self._hold_sync_key_lock(key):
            prior = self._existing_ingress(body, ev)
            if prior and prior.get('status') == 'awaiting_file':
                # 补传时缺少序号也必须回原有序队列，否则后续消息永远越不过屏障。
                ev['collector_id'] = authed_source_id or ev.get('collector_id') or f"im:{ev['self_id']}"
                ack = self._admit_im_event(event, ev, sync_key=key, barrier=prior)
                return 200, {**ack, 'parsed': False, 'turn': None}
            return self._admit_sync_event(body, event, ev, sid, key, prior, authed_source_id, parse,
                                          manual_simulation=manual_simulation)

    def _admit_sync_event(self, body, event, ev, sid, key, prior, authed_source_id, parse, *, manual_simulation=False):
        """在同一条登记锁内重用首次的同步执行方式。数据库租约仍由写事务检查。"""
        if prior:
            domain = prior['domain']
            sid = prior.get('session_id') or sid
        else:
            domain = self.source_auth.resolve_domain(
                source_id=authed_source_id or str(body.get('source_id') or ''),
                source_account_id=ev['self_id'], explicit_domain=body.get('domain'), fallback_domain='money_market',
            )
        try:
            deal_rule = self._money_deal_rule(body) if domain == 'money_market' else None
        except ValueError:
            return 422, {'error': 'DEAL_CONDITION_RULE_INVALID'}
        mid = ev['message_id']
        ack = {'accepted': True, 'ignored': False, 'domain': domain, 'session_id': sid,
               'message_id': mid, 'raw_message_emitted': False, 'raw_mq_published': 0,
               'parsed': False, 'turn': None, 'duplicate': True}
        stamp = ev['time_ms'] if body.get('time') is not None else 0
        if prior:
            if prior.get('status') != 'sync_pending':
                return 200, ack
            if prior.get('source_id') != (authed_source_id or 'legacy'):
                raise PermissionError('COLLECTOR_ID_MISMATCH')
            key = prior.get('message_id') or key
            stamp = prior['occurred_at_ms']
            parse = prior.get('parse', True)
            # 已写出的原始 MQ 和同步回执均按无序号入口的默认序号处理。
            ev = {**ev, 'message_seq': 1}
        digest = event_digest(ev, sequence=0, time_ms=stamp)
        if ev['attachments'] and self.im_atomic_file_check:
            if any(not a['file_id'] and not a['ref'] for a in ev['attachments']):
                return 422, {'error': 'ATTACHMENT_FILE_ID_REQUIRED'}
            _, failed = self._verify_attachments_list(ev['attachments'])
            if failed:
                raise ImAttachmentRollbackError(
                    failed, message_id=mid, session_id=sid, domain=domain, time_ms=ev['time_ms'],
                    message_seq=ev['message_seq'])
        if self.db_store is not None:
            try:
                claim = self.db_store.claim_sync_message(
                    key, digest, domain, sid, authed_source_id or 'legacy', time_ms=stamp,
                    native_key=ev['internal_message_id'], parse=parse)
            except MessageIdConflictError:
                raise
            except StorageConflictError as exc:
                if str(exc) == 'INGRESS_RECHECK':
                    winner = self._existing_ingress(body, ev)
                    if winner and winner.get('status') not in ('sync_pending', 'awaiting_file'):
                        return 200, {**ack, 'domain': winner['domain'], 'session_id': winner['session_id']}
                elif str(exc) != 'SYNC_MESSAGE_BUSY':
                    raise
                return 503, {'error': 'SYNC_MESSAGE_BUSY', 'retryable': True}
            if claim is None:
                return 200, ack
        else:
            claim = (key, digest)
            self._remember_sync(claim, domain, sid, stamp, status='sync_pending', parse=parse,
                                source_id=authed_source_id or 'legacy')
        # 手工模拟的数字身份绑定，原始消息须在校验通过后随本轮入库。
        raw_sender = body.get('sender') if isinstance(body.get('sender'), dict) else {}
        manual_pair = (
            manual_simulation and parse and domain == 'money_market' and ev['content_type'] != 'file'
            and not authed_source_id and not ev.get('collector_id') and ev['message_type'] == 'private'
            and body.get('session_id') == sid and body.get('conversation_id', sid) == sid
            and ev['post_type'] == 'message_sent' and ev['self_id'] == ev['user_id']
            and ev['self_id'] != ev['peer_id'] and str(body.get('self_id')) == ev['self_id']
            and str(body.get('target_id')) == ev['peer_id'] and str(body.get('user_id')) == ev['self_id']
            and all(re.fullmatch(r'[0-9]+', item) for item in (ev['self_id'], ev['peer_id']))
            and not any(body.get(k) for k in ('source_account_id', 'counterparty_id', 'peer_id', 'source_id',
                                              'collector_id', 'our_party', 'counterparty', 'our_trader_name',
                                              'counterparty_name', 'our_institution', 'counterparty_institution',
                                              'sender_org', 'receiver_org'))
            and not (raw_sender.get('org') or raw_sender.get('institution'))
            and str(raw_sender.get('user_id', ev['user_id'])) == ev['user_id']
            and not any(ev.get(k) for k in ('self_name', 'sender_name')) and not body.get('target_name')
        )
        try:
            raw_deliveries = self.emit_repo_raw_message_once(
                build_repo_raw_event(event, ev), session_id=sid, seq_hint=ev['message_seq'],
            ) if domain == 'money_market' and not manual_pair else []
            ack.update(duplicate=False, raw_message_emitted=bool(raw_deliveries),
                       raw_mq_published=len(raw_deliveries))
            if parse and ev['content_type'] != 'file':
                payload = build_dispatch_payload(ev, domain, identity_profile=self.active_identity_snapshot())
                if deal_rule:
                    payload['deal_condition_rule'] = deal_rule
                payload.update(session_id=sid, conversation_id=sid, message_id=mid, time=stamp or None,
                               our_party=ev['self_id'], counterparty=ev['peer_name'])
                if manual_pair:
                    payload['_manual_im_event'] = build_repo_raw_event(event, ev)
                if ev.get('reply'):
                    payload['reply_to_message_id'] = ev['reply']['id']
                    if payload.get('reply_snapshot'):
                        payload['reply_snapshot']['message_id'] = ev['reply']['id']
                ack.update(parsed=True, turn=self.parse_message(payload, sync_claim=claim))
                if manual_pair:
                    count = sum(r.get('route') == 'repo_raw_message' for r in ack['turn']['mq_deliveries'])
                    ack.update(raw_message_emitted=bool(count), raw_mq_published=count)
            elif self.db_store is not None:
                self.db_store.finish_sync_message(claim)
            else:
                self._remember_sync(claim, domain, sid, stamp)
        except Exception:
            if self.db_store is not None:
                # 已随业务提交的登记不能因后续推送或网络错误被改回未处理。
                self.db_store.finish_sync_message(claim, failed=True)
            raise
        return 200, ack

    def _bg_claim_and_parse_one(self, lock: threading.Lock, active_sessions: set[str]) -> bool:
        if self.db_store is None:
            return False
        now_mono = time.monotonic()
        with self._quota_pause_lock:
            paused_until = self._quota_paused_until
        if now_mono < paused_until:
            return False
        lease_ms = PARSE_LEASE_SECONDS * 1000
        with lock:
            claim = self.db_store.claim_next_queued_qidian_message(
                exclude_session_keys=tuple(active_sessions),
                lease_ms=lease_ms,
            )
            if claim is None:
                return False
            skey = f"{claim['domain']}::{claim['session_id']}"
            active_sessions.add(skey)
        try:
            disp = claim.get('dispatch_payload') or {}
            if not disp:
                raise ValueError('QUEUE_DISPATCH_PAYLOAD_MISSING')
            # 租约来自消费线程，不能由外部消息指定，也不进入消息内容。
            self._tls.queue_claim = claim
            try:
                with maintain_parse_lease(lambda: self.db_store.renew_queued_qidian_message(claim, lease_ms=lease_ms)):
                    self.parse_message(disp)
            finally:
                self._tls.queue_claim = None
            return True
        except ImAttachmentRollbackError as rbe:
            req_fids = [str(f.get('file_id') or '') for f in rbe.failed_files if f.get('file_id')]
            reason_s = 'ATTACHMENT_FILE_VERIFY_FAILED:' + ','.join(
                f"{f.get('file_id') or '?'}:{f.get('reason') or 'VERIFY_FAILED'}" for f in rbe.failed_files
            )
            self.logger.warning(
                '[ASYNC-PARSE-ROLLBACK] message_id=%s session=%s awaiting_file=%s',
                claim.get('message_id'),
                claim.get('session_id'),
                reason_s,
            )
            self.db_store.transition_claimed_to_awaiting_file(
                claim,
                required_file_ids=req_fids,
                reason=reason_s,
            )
            return True
        except Exception as exc:
            err_s = f'{type(exc).__name__}:{exc}'
            if is_dify_quota_exhausted(exc) or str(exc).strip() == DIFY_QUOTA_EXHAUSTED:
                pause_s = self._quota_pause_seconds
                with self._quota_pause_lock:
                    self._quota_paused_until = max(self._quota_paused_until, time.monotonic() + pause_s)
                self.logger.error(
                    '[ASYNC-PARSE-QUOTA] message_id=%s attempt=%s quota exhausted; requeuing with backoff and pausing consumer %.1fs: %s',
                    claim.get('message_id'),
                    claim.get('attempts'),
                    pause_s,
                    err_s,
                )
                # 单条消息原有的一分钟最短退避保留，长暂停不得再被普通重试上限截断。
                if not self.db_store.finish_queued_qidian_message(
                    claim, error=DIFY_QUOTA_EXHAUSTED, quota_pause_ms=max(60_000, int(pause_s * 1000)),
                ):
                    self.logger.warning('[ASYNC-PARSE-QUOTA] QUEUE_LEASE_LOST message_id=%s', claim['message_id'])
                return False
            self.logger.warning('[ASYNC-PARSE] message_id=%s attempt=%s failed: %s', claim.get('message_id'), claim.get('attempts'), err_s)
            if not self.db_store.finish_queued_qidian_message(claim, error=err_s):
                self.logger.warning('[ASYNC-PARSE] QUEUE_LEASE_LOST message_id=%s', claim['message_id'])
                return False
            return True
        finally:
            with lock:
                active_sessions.discard(skey)

    def _bg_claim_and_deliver_one(self, lock: threading.Lock, active_sessions: set[str]) -> bool:
        if self.db_store is None:
            return False
        with lock:
            claimed = self.db_store.claim_due_outbox_delivery(
                exclude_session_keys=tuple(active_sessions),
                lease_ms=max(10_000, self.pusher.timeout * 1000 + 10_000),
            )
            if claimed is None:
                return False
            skey = f"{claimed['domain']}::{claimed['session_id']}"
            active_sessions.add(skey)
        try:
            self.pusher.deliver_outbox_item(claimed)
            return True
        finally:
            with lock:
                active_sessions.discard(skey)

    def drain_async_queues(self, *, max_items: int = 200) -> dict:
        parsed_cnt = self._bg_coordinator.drain_parse(max_items=max_items)
        delivered_cnt = self._bg_coordinator.drain_deliver(max_items=max_items)
        return {'parsed': parsed_cnt, 'outbox_retried': delivered_cnt}

    def _resolve_im_domain(self, self_id: str) -> str:
        """外部 IM 消息业务域：事件 domain（调用方已处理）→ QIDIAN_ACCOUNT_DOMAINS_JSON[self_id] → IM_DEFAULT_DOMAIN。"""
        try:
            acc = (self.source_auth.routing_snapshot().get('account_domains') or {}).get(self_id)
        except Exception:
            acc = None
        return acc if acc in ('spot_bond', 'money_market') else self.im_default_domain

    def receive_im_event(
        self,
        event: dict,
        *,
        authed_collector_id: str | None = None,
        header_collector_id: str | None = None,
    ) -> dict:
        """POST /v1/messages：多外部 IM 采集端并发推送单条消息事件（go-cqhttp / OneBot v11 风格），经总控路由裁决分发至 bond_parser 或 repo_parser。"""
        ev = normalize_event(event, identity_profile=self.active_identity_snapshot())
        if ev['ignored']:
            return {'accepted': True, 'ignored': True, 'post_type': ev['post_type']}
        body_cid = ev.get('collector_id')
        hdr_cid = (header_collector_id or '').strip() or None
        if authed_collector_id:
            if (body_cid and body_cid != authed_collector_id) or (hdr_cid and hdr_cid != authed_collector_id):
                raise PermissionError('COLLECTOR_ID_MISMATCH')
            eff_cid = authed_collector_id
        else:
            eff_cid = body_cid or hdr_cid or f"im:{ev['self_id']}"
        ev['collector_id'] = eff_cid
        self._prepare_ingress_media(event, ev)
        _, key = legacy_scope(event, ev)
        with self._hold_sync_key_lock(key):
            prior = self._existing_ingress(event, ev, ordered=True)
            if not prior or prior.get('status') == 'awaiting_file':
                try:
                    return self._admit_im_event(event, ev, sync_key=key, barrier=prior)
                except StorageConflictError as exc:
                    if str(exc) != 'INGRESS_RECHECK':
                        raise
                    # 其他实例已在预检与登记之间认领同一消息。只按首收记录回查。
                    prior = self._existing_ingress(event, ev, ordered=True)
            if not prior or prior.get('status') == 'awaiting_file':
                raise StorageConflictError('INGRESS_RECHECK')
            if prior.get('status') == 'sync_pending':
                code, ack = self._admit_sync_event(event, event, ev, prior['session_id'], key, prior,
                                                   authed_collector_id, True)
                if code == 503:
                    raise StorageConflictError('SYNC_MESSAGE_BUSY')
                if code != 200:
                    raise ImEventError(ack['error'])
                return {**ack, 'status': 'duplicate' if ack['duplicate'] else 'processed',
                        'collector_id': eff_cid, 'message_seq': ev['message_seq']}
            return {'accepted': True, 'ignored': False, 'duplicate': True, 'raw_message_emitted': False,
                    'status': 'duplicate', 'collector_id': eff_cid, 'message_id': ev['message_id'],
                    'session_id': prior.get('session_id') or ev['session_id'], 'domain': prior['domain'],
                    'target_parser': DOMAIN_TO_PARSER[prior['domain']], 'direction': ev['direction'],
                    'message_type': ev['message_type'], 'self_id': ev['self_id'], 'time_ms': ev['time_ms'],
                    'message_seq': ev['message_seq']}

    def _admit_im_event(self, event, ev, *, sync_key, barrier=None):
        eff_cid = ev['collector_id']
        if barrier:
            if (barrier.get('repair') or {}).get('collector_id', eff_cid) != eff_cid:
                raise PermissionError('COLLECTOR_ID_MISMATCH')
            ev = {**ev, 'domain': barrier['domain'], 'target_parser': DOMAIN_TO_PARSER[barrier['domain']],
                  'message_seq': barrier['source_sequence']}
            ev['immutable_sha256'] = event_digest(ev)
        expected_digest = barrier['immutable_sha256'] if barrier else None
        peer_route_label = ' '.join(
            dict.fromkeys(
                str(x).strip()
                for x in (ev.get('peer_name'), ev.get('peer_id'), ev.get('self_name') or ev.get('self_id'))
                if x and str(x).strip()
            )
        )
        reply_txt_hint = str((ev.get('reply') or {}).get('text') or '').strip() if isinstance(ev.get('reply'), dict) else ''
        route_raw_text = f"{ev['raw_text']}\n{reply_txt_hint}".strip() if reply_txt_hint else ev['raw_text']
        decision = self.decide_parser_route(
            explicit_parser=ev.get('target_parser'),
            explicit_domain=ev.get('domain'),
            collector_id=eff_cid,
            source_id=f"im:{ev['self_id']}",
            account_id=ev['self_id'],
            our_party=ev.get('self_name') or ev['self_id'],
            session_id=ev['session_id'],
            conversation_id=ev['session_id'],
            group_id=ev.get('group_id'),
            group_name=ev.get('group_name'),
            peer_id=ev.get('peer_id'),
            peer_name=peer_route_label or ev.get('peer_name'),
            raw_text=route_raw_text,
            fallback_domain=self.im_default_domain,
            im_order=(ev['time_ms'], ev['message_seq']),
            im_reply_id=(ev.get('reply') or {}).get('internal_id'),
        )
        domain = decision.domain
        route_dec_dict = decision.to_dict()
        self.parser_router.record_dispatch(
            decision,
            protocol='im_event',
            self_id=ev['self_id'],
            session_id=ev['session_id'],
            message_id=ev['message_id'],
        )
        payload = build_dispatch_payload(
            ev,
            domain,
            route_decision=route_dec_dict,
            identity_profile=self.active_identity_snapshot(),
        )
        if domain == 'money_market':
            try:
                rule = self._money_deal_rule(event)
            except ValueError:
                raise ImEventError('DEAL_CONDITION_RULE_INVALID') from None
            if rule:
                payload['deal_condition_rule'] = rule
        self.normalize_inbound_message(payload)
        ack = {
            'accepted': True,
            'ignored': False,
            'duplicate': False,
            'raw_message_emitted': False,
            'status': 'queued',
            'collector_id': eff_cid,
            'self_id': ev['self_id'],
            'message_id': ev['message_id'],
            'message_type': ev['message_type'],
            'direction': ev['direction'],
            'session_id': ev['session_id'],
            'domain': domain,
            'target_parser': decision.target_parser,
            'route_decision': route_dec_dict,
            'time_ms': ev['time_ms'],
            'message_seq': ev['message_seq'],
        }
        mid = ev['internal_message_id']
        sha = ev['immutable_sha256']
        sess_key = (domain, ev['session_id'])
        if self.im_atomic_file_check and ev['attachments']:
            _verified_list, failed_files = self._verify_attachments_list(ev['attachments'])
            if failed_files:
                req_fids = [str(f.get('file_id') or '') for f in failed_files if f.get('file_id')]
                reason_str = 'ATTACHMENT_FILE_VERIFY_FAILED:' + ','.join(
                    f"{f.get('file_id') or '?'}:{f.get('reason') or 'VERIFY_FAILED'}" for f in failed_files
                )
                missing = [item['index'] for item in failed_files]
                guard = {'missing': missing, 'digest': repair_digest(ev, missing, ev['message_seq']),
                         'collector_id': eff_cid}
                if self.db_store is not None:
                    b_state = self.db_store.record_im_file_barrier(
                        source_id=f"im:{ev['self_id']}",
                        message_id=mid,
                        domain=domain,
                        session_id=ev['session_id'],
                        immutable_sha256=sha,
                        occurred_at_ms=ev['time_ms'],
                        source_sequence=ev['message_seq'],
                        required_file_ids=req_fids,
                        reason=reason_str,
                        dispatch_payload=None,
                        repair=guard, barrier_digest=expected_digest, sync_key=sync_key,
                    )
                    if b_state == 'duplicate':
                        return {**ack, 'duplicate': True, 'status': 'duplicate'}
                else:
                    with self._qidian_lock:
                        prev_sha = self._qidian_messages.get(mid)
                        if prev_sha is not None:
                            if prev_sha != sha:
                                raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                            return {**ack, 'duplicate': True, 'status': 'duplicate'}
                        self._im_session_barriers.setdefault(sess_key, {})[mid] = (
                            int(ev['time_ms']),
                            int(ev['message_seq']),
                        )
                        with self._repo_raw_msg_lock:
                            self._put_lru(self._sync_receipts, mid, {
                                'domain': domain, 'session_id': ev['session_id'], 'immutable_sha256': sha,
                                'source_sequence': ev['message_seq'], 'status': 'awaiting_file', 'repair': guard,
                            }, self._max_qidian_cache)
                self.logger.warning(
                    '[IM-ROLLBACK] self=%s session=%s mid=%s time_ms=%s seq=%s failed_files=%s',
                    ev['self_id'],
                    ev['session_id'],
                    ev['message_id'],
                    ev['time_ms'],
                    ev['message_seq'],
                    failed_files,
                )
                raise ImAttachmentRollbackError(
                    failed_files,
                    message_id=ev['message_id'],
                    session_id=ev['session_id'],
                    domain=domain,
                    time_ms=ev['time_ms'],
                    message_seq=ev['message_seq'],
                )

        if domain == 'money_market':
            payload['_repo_raw_event'] = build_repo_raw_event(event, ev)
        if self.db_store is not None:
            state = self.db_store.enqueue_im_message(
                source_id=f"im:{ev['self_id']}",
                message_id=mid,
                domain=domain,
                session_id=ev['session_id'],
                immutable_sha256=sha,
                occurred_at_ms=ev['time_ms'],
                source_sequence=ev['message_seq'],
                dispatch_payload=payload,
                available_at_ms=epoch_ms_now() + self.im_reorder_window_ms,
                sync_key=sync_key, barrier_digest=expected_digest,
            )
            ack['status'] = state
            ack['duplicate'] = state == 'duplicate'
            if state != 'duplicate' and domain == 'money_market':
                raw_dlvs = self.emit_repo_raw_message_once(
                    payload['_repo_raw_event'],
                    session_id=ev['session_id'],
                    seq_hint=ev['message_seq'],
                )
                ack['raw_message_emitted'] = len(raw_dlvs) > 0
            if state == 'queued':
                self._bg_coordinator.parse_wakeup.notify_all()
            self.logger.info(
                '[IM-INGRESS] self=%s session=%s mid=%s time_ms=%s seq=%s dir=%s status=%s',
                ev['self_id'], ev['session_id'], ev['message_id'], ev['time_ms'], ev['message_seq'], ev['direction'], state,
            )
            return ack
        queued_behind_barrier = False
        is_drainer = False
        my_done: dict = {'done': False, 'error': None, 'queued_behind_barrier': False}
        with self._qidian_lock:
            barriers = self._im_session_barriers.get(sess_key)
            if barriers and mid in barriers:
                barriers.pop(mid, None)
                if not barriers:
                    self._im_session_barriers.pop(sess_key, None)
            prev_sha = self._qidian_messages.get(mid)
            if prev_sha is not None:
                if prev_sha != sha:
                    raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                return {**ack, 'duplicate': True, 'status': 'duplicate'}
            self._put_lru(self._qidian_messages, mid, sha, self._max_qidian_cache)
            with self._repo_raw_msg_lock:
                self._put_lru(self._sync_receipts, mid, {
                    'domain': domain, 'session_id': ev['session_id'], 'immutable_sha256': sha,
                    'source_sequence': ev['message_seq'], 'status': 'queued',
                }, self._max_qidian_cache)
            cur_order = (int(ev['time_ms']), int(ev['message_seq']))
            active_barriers = self._im_session_barriers.get(sess_key) or {}
            min_barrier = min(active_barriers.values()) if active_barriers else None
            held_list = self._im_inline_held.setdefault(sess_key, [])
            if min_barrier is not None and min_barrier <= cur_order:
                held_list.append((cur_order[0], cur_order[1], mid, sha, payload, None))
                held_list.sort(key=lambda x: (x[0], x[1]))
                queued_behind_barrier = True
            else:
                held_list.append((cur_order[0], cur_order[1], mid, sha, payload, my_done))
                held_list.sort(key=lambda x: (x[0], x[1]))
                # P1-B7: 统一在会话级串行排空标志 (_im_inline_draining) 保护下按序消费，防止释放锁后新消息超车
                if sess_key not in self._im_inline_draining:
                    self._im_inline_draining.add(sess_key)
                    is_drainer = True
        if domain == 'money_market':
            raw_dlvs = self.emit_repo_raw_message_once(
                payload['_repo_raw_event'],
                session_id=ev['session_id'],
                seq_hint=ev['message_seq'],
            )
            ack['raw_message_emitted'] = len(raw_dlvs) > 0
        if queued_behind_barrier:
            return {**ack, 'status': 'queued', 'queued_behind_barrier': True}

        if not is_drainer:
            with self._qidian_lock:
                while not my_done['done']:
                    if sess_key not in self._im_inline_draining:
                        active_barriers = self._im_session_barriers.get(sess_key) or {}
                        min_barrier = min(active_barriers.values()) if active_barriers else None
                        held = self._im_inline_held.get(sess_key) or []
                        if held and (min_barrier is None or (held[0][0], held[0][1]) < min_barrier):
                            self._im_inline_draining.add(sess_key)
                            is_drainer = True
                            break
                        if min_barrier is not None and held and (held[0][0], held[0][1]) >= min_barrier:
                            my_done['queued_behind_barrier'] = True
                            my_done['done'] = True
                            for idx_h, h_item in enumerate(held):
                                if h_item[5] is my_done:
                                    held[idx_h] = (h_item[0], h_item[1], h_item[2], h_item[3], h_item[4], None)
                            break
                    self._im_inline_cond.wait(timeout=1.0)

        if is_drainer:
            barrier_item_exc: BaseException | None = None
            try:
                while True:
                    with self._qidian_lock:
                        active_barriers = self._im_session_barriers.get(sess_key) or {}
                        min_barrier = min(active_barriers.values()) if active_barriers else None
                        held = self._im_inline_held.get(sess_key) or []
                        if not held or (min_barrier is not None and (held[0][0], held[0][1]) >= min_barrier):
                            if not held:
                                self._im_inline_held.pop(sess_key, None)
                            else:
                                for idx_h, h_item in enumerate(held):
                                    h_box = h_item[5]
                                    if h_box is not None and not h_box['done']:
                                        h_box['queued_behind_barrier'] = True
                                        h_box['done'] = True
                                        held[idx_h] = (h_item[0], h_item[1], h_item[2], h_item[3], h_item[4], None)
                            break
                        next_item = held.pop(0)
                        if not held:
                            self._im_inline_held.pop(sess_key, None)
                    _t_ms, _seq_n, item_mid, _item_sha, item_payload, item_box = next_item
                    try:
                        self.parse_message(item_payload)
                    except BaseException as exc:
                        with self._qidian_lock:
                            self._qidian_messages.pop(item_mid, None)
                            with self._repo_raw_msg_lock:
                                self._sync_receipts.pop(item_mid, None)
                            if item_box is not None:
                                item_box['error'] = exc
                                item_box['done'] = True
                                self._im_inline_cond.notify_all()
                        if item_box is None:
                            barrier_item_exc = exc
                            break
                        if item_box is my_done:
                            break
                    else:
                        if item_box is not None:
                            with self._qidian_lock:
                                item_box['done'] = True
                                self._im_inline_cond.notify_all()
            finally:
                with self._qidian_lock:
                    self._im_inline_draining.discard(sess_key)
                    self._im_inline_cond.notify_all()
            if barrier_item_exc is not None:
                raise barrier_item_exc

        if my_done['error'] is not None:
            raise my_done['error']
        if my_done['queued_behind_barrier']:
            return {**ack, 'status': 'queued', 'queued_behind_barrier': True}
        return {**ack, 'status': 'processed'}

    def receive_im_file(
        self,
        content_type: str,
        body: bytes,
        query: dict,
        headers: dict[str, str] | None = None,
    ) -> dict:
        """POST /v1/files：转存对话里的图片/语音/视频/文件，严格校验 sha256/size 并返回 file_id。"""
        upload = parse_upload(content_type, body, query, headers=headers)
        out = self.media_store.save(upload)
        if self.db_store is not None:
            released = self.db_store.release_im_messages_awaiting_file(out['file_id'], self.media_store.verify)
            if released > 0:
                out['released_awaiting_messages'] = released
                self._bg_coordinator.parse_wakeup.notify_all()
        self.logger.info('[IM-FILE] file_id=%s type=%s size=%s duplicate=%s', out['file_id'], out['type'], out['size'], out['duplicate'])
        return out

    def receive_qidian_batch(
        self,
        body: dict,
        *,
        authed_source_id: str | None = None,
        default_domain: str = 'money_market',
        ingest_mode: str | None = None,
    ) -> tuple[int, dict, dict[str, str]]:
        """兼容 QTrade / 企点 `windows_reader` 标准 `POST /v1/qidian/batches` (`huaxia.qidian.v1`) 协议入口。"""
        if not isinstance(body, dict) or body.get('protocol') != 'huaxia.qidian.v1':
            return 422, {'error': 'QIDIAN_SOURCE_MISMATCH'}, {}
        source_id = body.get('source_id')
        if not isinstance(source_id, str) or not source_id.strip() or len(source_id) > 255:
            return 422, {'error': 'QIDIAN_SOURCE_MISMATCH'}, {}
        if authed_source_id is not None and source_id != authed_source_id:
            return 422, {'error': 'QIDIAN_SOURCE_MISMATCH'}, {}

        batch_id = body.get('batch_id')
        if not isinstance(batch_id, str) or not re.fullmatch(r'[a-f0-9]{32}', batch_id):
            return 422, {'error': 'BATCH_ID_INVALID'}, {}

        status = body.get('status')
        if not isinstance(status, dict) or any(
            k not in status or (status[k] is not None and type(status[k]) is not bool)
            for k in ('client_running', 'logged_in', 'online')
        ):
            return 422, {'error': 'CLIENT_STATUS_INVALID'}, {}
        if 'account_id' not in status or (status['account_id'] is not None and (not isinstance(status['account_id'], str) or not status['account_id'].strip())):
            return 422, {'error': 'CLIENT_ACCOUNT_INVALID'}, {}
        if not isinstance(status.get('capture_status'), str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', status['capture_status']):
            return 422, {'error': 'CAPTURE_STATUS_INVALID'}, {}
        try:
            obs = datetime.fromisoformat(str(status['observed_at']).replace('Z', '+00:00'))
            if obs.utcoffset() != timedelta(0):
                raise ValueError
        except Exception:
            return 422, {'error': 'OBSERVED_AT_INVALID'}, {}

        messages = body.get('messages')
        if not isinstance(messages, list) or len(messages) > 100:
            return 422, {'error': 'QIDIAN_BATCH_SIZE_INVALID'}, {}

        normalized_msgs: list[dict] = []
        msg_hashes: list[tuple[str, str]] = []
        intra_batch_shas: dict[str, str] = {}
        for m in messages:
            if not isinstance(m, dict):
                return 422, {'error': 'MESSAGE_OBJECT_REQUIRED'}, {}
            for req_k in ('message_id', 'conversation_id', 'source_account_id', 'sender_id', 'message_time'):
                if not isinstance(m.get(req_k), str) or not m[req_k].strip():
                    return 422, {'error': f'{req_k.upper()}_REQUIRED'}, {}
            raw_conv_type = m.get('conversation_type')
            if raw_conv_type is None:
                eff_conv_type = 'single'
            elif isinstance(raw_conv_type, str) and raw_conv_type in ('single', 'group', 'private'):
                eff_conv_type = 'group' if raw_conv_type == 'group' else 'single'
            else:
                return 422, {'error': 'CONVERSATION_TYPE_INVALID'}, {}

            try:
                raw_mt = m['message_time'].strip()
                if 'T' not in raw_mt and 't' not in raw_mt and ' ' not in raw_mt:
                    raise ValueError('MESSAGE_TIME_NOT_DATETIME')
                parsed_mt = datetime.fromisoformat(raw_mt.replace('Z', '+00:00'))
                if parsed_mt.tzinfo is None or parsed_mt.utcoffset() is None:
                    raise ValueError('MESSAGE_TIME_TZ_REQUIRED')
                _ = _instant(m)
            except Exception:
                return 422, {'error': 'MESSAGE_TIME_INVALID'}, {}

            if m.get('message_direction') not in ('sent', 'received'):
                return 422, {'error': 'MESSAGE_DIRECTION_INVALID'}, {}
            if not isinstance(m.get('raw_text'), str) or len(m['raw_text']) > 16000:
                return 422, {'error': 'RAW_TEXT_INVALID'}, {}
            if type(m.get('source_text_complete')) is not bool:
                return 422, {'error': 'SOURCE_QUALITY_NOT_BOOLEAN'}, {}
            if 'source_sequence' in m and m['source_sequence'] is not None:
                if type(m['source_sequence']) is not int or not (-(1 << 63) <= m['source_sequence'] < (1 << 63)):
                    return 422, {'error': 'SOURCE_SEQUENCE_INVALID'}, {}
            raw_ct = m.get('content_type', 'text')
            if raw_ct not in ('text', 'image', 'mixed'):
                return 422, {'error': 'MESSAGE_CONTENT_TYPE_INVALID'}, {}
            attachments = m.get('original_images', [])
            if not isinstance(attachments, list) or len(attachments) > 16:
                return 422, {'error': 'IMAGE_LIST_INVALID'}, {}
            for img in attachments:
                if not isinstance(img, dict) or not isinstance(img.get('status'), str) or not img['status']:
                    return 422, {'error': 'IMAGE_STATUS_INVALID'}, {}
                if img['status'] == 'available':
                    try:
                        img_bytes = base64.b64decode(img['data_base64'], validate=True)
                    except Exception:
                        return 422, {'error': 'IMAGE_BYTES_INVALID'}, {}
                    if not img_bytes or type(img.get('size_bytes')) is not int or len(img_bytes) != img['size_bytes'] or hashlib.sha256(img_bytes).hexdigest() != img.get('sha256'):
                        return 422, {'error': 'IMAGE_IDENTITY_MISMATCH'}, {}

            eff_ct = raw_ct
            if attachments and eff_ct == 'text':
                eff_ct = 'mixed' if m['raw_text'].strip() else 'image'
            if m.get('reply_snapshot') is not None and (
                not isinstance(m['reply_snapshot'], dict)
                or not isinstance(m['reply_snapshot'].get('raw_text', ''), str)
                or len(m['reply_snapshot'].get('raw_text', '') or '') > 16000
            ):
                return 422, {'error': 'REPLY_SNAPSHOT_INVALID'}, {}
            if m.get('vision') is not None and m['vision'] not in ('on', 'off', 'auto'):
                return 422, {'error': 'VISION_MODE_INVALID'}, {}

            msha = compute_immutable_message_sha256(m)
            mid = m['message_id']
            if mid in intra_batch_shas and intra_batch_shas[mid] != msha:
                return 409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'}, {}
            intra_batch_shas[mid] = msha
            msg_hashes.append((mid, msha))
            normalized_msgs.append({**m, '_eff_content_type': eff_ct, '_eff_conv_type': eff_conv_type})

        eff_mode = str(ingest_mode or body.get('ingest_mode') or self.qidian_ingest_mode or 'sync').strip().lower()
        if eff_mode not in ('sync', 'async'):
            return 422, {'error': 'QIDIAN_INGEST_MODE_INVALID'}, {}
        if eff_mode == 'async' and self.db_store is None:
            return 422, {'error': 'ASYNC_INGEST_REQUIRES_DATABASE'}, {}

        db_src_dom = self.db_store.get_collector_source_domain(source_id) if self.db_store is not None else None
        own_id_prof = self.active_identity_snapshot()
        msg_entries: list[dict] = []
        for m, (mid, msha) in zip(normalized_msgs, msg_hashes):
            eff_ct = m['_eff_content_type']
            attachments = m.get('original_images') or []
            has_text = bool((m.get('raw_text') or '').strip())
            sess_id = f"{m['source_account_id']}-{m['conversation_id']}"
            # 保持同一会话 sent/received 两端 counterparty 一致，避免交替写入 conversation_id 与 sender_id 引发误报 DIALOG_PARTY_MISMATCH
            peer = m['conversation_id'].strip() or m['sender_id']
            r_dir, r_role = resolve_sender_party(
                sender_id=m['sender_id'],
                sender_name=m.get('sender_name'),
                sender_org=m.get('sender_org'),
                self_id=m['source_account_id'],
                raw_role=m['message_direction'],
                our_party=m['source_account_id'],
                counterparty=peer,
                profile=own_id_prof,
            )
            eff_dir = r_dir if r_dir in ('sent', 'received') else m['message_direction']
            eff_party_role = (
                r_role
                if r_role != 'unknown'
                else ('own_trader' if eff_dir == 'sent' else 'counterparty')
            )
            peer_hint = peer
            explicit_dom = m.get('domain') or body.get('domain') or db_src_dom
            explicit_tp = m.get('target_parser') or m.get('parser') or body.get('target_parser')
            if explicit_dom or explicit_tp or source_id in (self.parser_router.config_snapshot().get('collector_routes') or {}) or m['source_account_id'] in (self.parser_router.config_snapshot().get('account_routes') or {}):
                q_dec = self.decide_parser_route(
                    explicit_parser=str(explicit_tp) if explicit_tp is not None else None,
                    explicit_domain=str(explicit_dom) if explicit_dom is not None else None,
                    collector_id=source_id,
                    source_id=source_id,
                    account_id=m['source_account_id'],
                    our_party=m['source_account_id'],
                    session_id=sess_id,
                    conversation_id=m['conversation_id'],
                    peer_name=peer_hint,
                    raw_text=m.get('raw_text') or '',
                    fallback_domain=self.source_auth.resolve_domain(
                        source_id=source_id,
                        source_account_id=m['source_account_id'],
                        explicit_domain=None,
                        fallback_domain=default_domain,
                    ),
                )
            else:
                resolved_fb = self.source_auth.resolve_domain(
                    source_id=source_id,
                    source_account_id=m['source_account_id'],
                    explicit_domain=None,
                    fallback_domain=default_domain,
                )
                q_dec = RouteDecision(
                    target_parser=DOMAIN_TO_PARSER[resolved_fb],
                    domain=resolved_fb,
                    matched_layer='L7_DEFAULT',
                    reason=f'企点采集席位 {source_id} 默认路由 -> {DOMAIN_TO_PARSER[resolved_fb]}',
                    collector_id=source_id,
                    confidence=1.0,
                )
            dom = q_dec.domain
            if dom == 'money_market':
                try:
                    validate_deal_condition_rule(m.get('deal_condition_rule'))
                except ValueError:
                    return 422, {'error': 'DEAL_CONDITION_RULE_INVALID'}, {}
            self.parser_router.record_dispatch(
                q_dec,
                protocol='qidian_batch',
                self_id=m['source_account_id'],
                session_id=sess_id,
                message_id=mid,
            )
            occ_ms = int(_instant(m).timestamp() * 1000)
            seq_val = m.get('source_sequence')
            seq_int = seq_val if isinstance(seq_val, int) and not isinstance(seq_val, bool) else 0
            disp_obj = None
            if has_text or eff_ct in ('image', 'mixed') or bool(attachments):
                imgs_avail = bool(attachments) and all(isinstance(im, dict) and im.get('status') == 'available' for im in attachments)
                disp_obj = {
                    'domain': dom,
                    'message_id': mid,
                    'session_id': sess_id,
                    'conversation_id': m['conversation_id'],
                    'conversation_type': m['_eff_conv_type'],
                    'our_party': m['source_account_id'],
                    'self_id': m['source_account_id'],
                    'counterparty': peer,
                    'sender_id': m['sender_id'],
                    'message_direction': eff_dir,
                    'sender_party_role': eff_party_role,
                    'message_time': m['message_time'],
                    'content_type': eff_ct,
                    'raw_text': m['raw_text'],
                    'images_present': imgs_avail,
                    'original_images': attachments,
                    'source_text_complete': m['source_text_complete'],
                    'source_sequence': m.get('source_sequence'),
                    'reply_to_message_id': m.get('reply_to_message_id'),
                    'reply_reference': m.get('reply_reference'),
                    'collector_id': source_id,
                    'route_decision': q_dec.to_dict(),
                }
                if own_id_prof != DEFAULT_OWN_IDENTITY_PROFILE:
                    disp_obj['identity_profile'] = own_id_prof
                for opt_k in ('sender_name', 'sender_org', 'reply_snapshot', 'vision', 'ocr_output',
                              'target_quote_id', 'target_ordinal', 'reference_source_account_id',
                              'target_record_id', 'collateral_record_id', 'list_revision',
                              'reference_conversation_id', 'reference_counterparty_id', 'counterparty_id', 'deal_condition_rule'):
                    if m.get(opt_k) is not None:
                        disp_obj[opt_k] = m[opt_k]
            msg_entries.append({
                'message_id': mid,
                'immutable_sha256': msha,
                'legacy_message_digests': tuple(legacy_message_digests(m)),
                'domain': dom,
                'session_id': sess_id,
                'occurred_at_ms': occ_ms,
                'source_sequence': seq_int,
                'dispatch_payload': disp_obj,
            })

        batch_canon = hashlib.sha256(json.dumps(body, sort_keys=True, ensure_ascii=False).encode('utf-8')).hexdigest()
        ack_body: dict = {'protocol': 'huaxia.qidian.v1', 'source_id': source_id, 'batch_id': batch_id, 'accepted': True}
        ack_headers = {'X-Huaxia-Batch-ID': batch_id}
        bkey = (source_id, batch_id)
        observed_iso = str(status['observed_at'])

        while True:
            wait_ev: threading.Event | None = None
            claimed_inflight_mids: list[tuple[str, str]] = []
            already_known_mids: set[str] = set()
            with self._qidian_lock:
                if bkey in self._qidian_batches:
                    if self._qidian_batches[bkey] != batch_canon:
                        return 409, {'error': 'BATCH_ID_CONFLICT'}, {}
                    self._qidian_batches.move_to_end(bkey)
                    return 200, ack_body, ack_headers

                inflight_hit = self._qidian_inflight_batches.get(bkey)
                if inflight_hit is not None:
                    if inflight_hit[0] != batch_canon:
                        return 409, {'error': 'BATCH_ID_CONFLICT'}, {}
                    wait_ev = inflight_hit[1]
                else:
                    msg_wait_ev: threading.Event | None = None
                    for mid, msha in msg_hashes:
                        prev_sha = self._qidian_messages.get(mid)
                        if prev_sha is not None:
                            if prev_sha != msha:
                                return 409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'}, {}
                            already_known_mids.add(mid)
                            continue
                        inflight_m = self._qidian_inflight_messages.get(mid)
                        if inflight_m is not None:
                            if inflight_m[0] != msha:
                                return 409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'}, {}
                            msg_wait_ev = inflight_m[1]
                            break
                    if msg_wait_ev is not None:
                        wait_ev = msg_wait_ev
                    else:
                        done_ev = threading.Event()
                        self._qidian_inflight_batches[bkey] = (batch_canon, done_ev)
                        seen_claim: set[str] = set()
                        for mid, msha in msg_hashes:
                            if mid in already_known_mids or mid in seen_claim:
                                continue
                            seen_claim.add(mid)
                            self._qidian_inflight_messages[mid] = (msha, done_ev)
                            claimed_inflight_mids.append((mid, msha))
                        break

            if wait_ev is not None:
                wait_ev.wait(timeout=360.0)

        # PERF-P0-2: 释放 self._qidian_lock 后再执行数据库事务、原始 MQ/Kafka 发布与解析，避免慢 I/O 阻塞其他批次。
        try:
            if self.db_store is not None:
                try:
                    db_prep = self.db_store.precheck_or_enqueue_qidian_batch(
                        source_id=source_id,
                        batch_id=batch_id,
                        payload_sha256=batch_canon,
                        status_meta=dict(status),
                        observed_iso=observed_iso,
                        msg_entries=msg_entries,
                        ingest_mode=eff_mode,
                    )
                except BatchIdConflictError:
                    return 409, {'error': 'BATCH_ID_CONFLICT'}, {}
                except MessageIdConflictError:
                    return 409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'}, {}

                if db_prep['duplicate_batch']:
                    with self._qidian_lock:
                        self._put_lru(self._qidian_batches, bkey, batch_canon, self._max_qidian_cache)
                    return 200, ack_body, ack_headers

                to_dispatch = list(db_prep['to_dispatch'])
                new_entries = list(db_prep['new_entries'])
                new_msg_hashes = [(e['message_id'], e['immutable_sha256']) for e in new_entries]

                if eff_mode == 'async':
                    new_mids_set = {e['message_id'] for e in new_entries}
                    for raw_m, ent in zip(normalized_msgs, msg_entries):
                        if ent['domain'] == 'money_market' and ent['message_id'] in new_mids_set:
                            self.emit_repo_raw_message_once(raw_m, session_id=ent['session_id'], seq_hint=ent['source_sequence'] or 1)
                    self._bg_coordinator.parse_wakeup.notify_all()
                    with self._qidian_lock:
                        self._put_lru(self._qidian_batches, bkey, batch_canon, self._max_qidian_cache)
                        for mid, msha in new_msg_hashes:
                            self._put_lru(self._qidian_messages, mid, msha, self._max_qidian_cache)
                        prev_st = self._qidian_status.get(source_id)
                        prev_obs = None
                        if prev_st and prev_st.get('observed_at'):
                            try:
                                prev_obs = datetime.fromisoformat(str(prev_st['observed_at']).replace('Z', '+00:00'))
                            except Exception:
                                prev_obs = None
                        if prev_obs is None or obs >= prev_obs:
                            self._put_lru(self._qidian_status, source_id, dict(status), self._max_sessions)
                    return 200, {**ack_body, 'ingest_mode': 'async', 'queued_messages': len(to_dispatch)}, ack_headers
            else:
                to_dispatch = []
                new_entries = []
                new_msg_hashes = []
                seen_in_batch: set[str] = set()
                for entry in msg_entries:
                    mid = entry['message_id']
                    msha = entry['immutable_sha256']
                    if mid in already_known_mids or mid in seen_in_batch:
                        continue
                    seen_in_batch.add(mid)
                    new_entries.append(entry)
                    new_msg_hashes.append((mid, msha))
                    if entry['dispatch_payload'] is not None:
                        to_dispatch.append(entry['dispatch_payload'])

            new_sync_mids = {m_id for m_id, _ in new_msg_hashes}
            for raw_m, ent in zip(normalized_msgs, msg_entries):
                if ent['domain'] == 'money_market' and ent['message_id'] in new_sync_mids:
                    self.emit_repo_raw_message_once(raw_m, session_id=ent['session_id'], seq_hint=ent['source_sequence'] or 1)
            if to_dispatch:
                to_dispatch.sort(
                    key=lambda item: (
                        _instant(item),
                        item.get('source_sequence') if isinstance(item.get('source_sequence'), int) and not isinstance(item.get('source_sequence'), bool) else 0,
                    )
                )
                self.parse_batch(to_dispatch, default_domain=default_domain, reset_before=False)

            if self.db_store is not None:
                self.db_store.finalize_sync_qidian_batch(
                    source_id=source_id,
                    batch_id=batch_id,
                    payload_sha256=batch_canon,
                    message_count=len(msg_entries),
                    status_meta=dict(status),
                    observed_iso=observed_iso,
                    new_entries=new_entries,
                )

            with self._qidian_lock:
                self._put_lru(self._qidian_batches, bkey, batch_canon, self._max_qidian_cache)
                for mid, msha in new_msg_hashes:
                    self._put_lru(self._qidian_messages, mid, msha, self._max_qidian_cache)
                prev_st = self._qidian_status.get(source_id)
                prev_obs = None
                if prev_st and prev_st.get('observed_at'):
                    try:
                        prev_obs = datetime.fromisoformat(str(prev_st['observed_at']).replace('Z', '+00:00'))
                    except Exception:
                        prev_obs = None
                if prev_obs is None or obs >= prev_obs:
                    self._put_lru(self._qidian_status, source_id, dict(status), self._max_sessions)
        finally:
            with self._qidian_lock:
                self._qidian_inflight_batches.pop(bkey, None)
                for mid, _ in claimed_inflight_mids:
                    cur = self._qidian_inflight_messages.get(mid)
                    if cur is not None and cur[1] is done_ev:
                        self._qidian_inflight_messages.pop(mid, None)
                done_ev.set()

        return 200, ack_body, ack_headers

    def receive_webhook_messages(
        self,
        body: dict,
        *,
        raw_bytes: bytes = b'',
        timestamp_hdr: str | None = None,
        signature_hdr: str | None = None,
        ingest_mode: str = 'sync',
    ) -> tuple[int, dict]:
        """通用第三方系统/OMS 上游 Webhook 接入端点（支持 HMAC-SHA256 验签、单条/批量与同步/异步模式）。"""
        if self.upstream_webhook_secret:
            ok_sig, reason = verify_webhook_signature(
                self.upstream_webhook_secret,
                raw_bytes,
                timestamp_hdr,
                signature_hdr,
            )
            if not ok_sig:
                return 401, {'error': reason}

        source_id = str(body.get('source_id') or 'webhook-external').strip() or 'webhook-external'
        eff_mode = str(ingest_mode or body.get('ingest_mode') or 'sync').strip().lower()
        if eff_mode not in ('sync', 'async'):
            return 422, {'error': 'WEBHOOK_INGEST_MODE_INVALID'}

        raw_msgs = body.get('messages')
        is_single = False
        if raw_msgs is None:
            is_single = True
            raw_msgs = [body]
        if not isinstance(raw_msgs, list) or not raw_msgs:
            return 422, {'error': 'WEBHOOK_MESSAGES_EMPTY'}

        prepared: list[dict] = []
        for idx, item in enumerate(raw_msgs, 1):
            if not isinstance(item, dict):
                return 422, {'error': f'INVALID_MESSAGE_AT_{idx}'}
            merged = dict(item)
            wh_our = str(merged.get('our_party') or merged.get('source_account_id') or '')
            wh_peer = str(merged.get('counterparty') or merged.get('counterparty_name') or '')
            wh_sid = str(merged.get('session_id') or merged.get('conversation_id') or '')
            wh_dec = self.decide_parser_route(
                explicit_parser=merged.get('target_parser') or merged.get('parser') or body.get('target_parser'),
                explicit_domain=merged.get('domain') or body.get('domain'),
                collector_id=source_id,
                source_id=source_id,
                account_id=wh_our or None,
                our_party=wh_our or None,
                session_id=wh_sid or None,
                conversation_id=wh_sid or None,
                peer_name=wh_peer or None,
                raw_text=str(merged.get('raw_text') or merged.get('content') or ''),
                fallback_domain='spot_bond',
            )
            self.parser_router.record_dispatch(
                wh_dec,
                protocol='webhook',
                self_id=wh_our or None,
                session_id=wh_sid or None,
                message_id=str(merged.get('message_id') or ''),
            )
            merged['domain'] = wh_dec.domain
            merged['collector_id'] = source_id
            merged['route_decision'] = wh_dec.to_dict()
            prepared.append(merged)

        if eff_mode == 'async':
            return self._enqueue_prepared_messages(source_id, prepared, body, raw_bytes)

        if is_single:
            return 200, self.parse_message(prepared[0])
        return 200, self.parse_batch(prepared, default_domain=prepared[0]['domain'])

    def _enqueue_prepared_messages(
        self, source_id: str, prepared: list[dict], body: dict, raw_bytes: bytes = b'',
    ) -> tuple[int, dict]:
        """分别完成渠道鉴权和逐条路由后，共用同一个持久队列入口。"""
        if self.db_store is None:
            return 422, {'error': 'ASYNC_INGEST_REQUIRES_DATABASE'}
        batch_id = hashlib.sha256((str(body.get('batch_id') or uuid.uuid4().hex)).encode('utf-8')).hexdigest()[:32]
        now_utc = utc_now_iso()
        entries = []
        for p_item in prepared:
            dom, sid, norm_m = self.normalize_inbound_message(p_item)
            p_disp = {**p_item, 'domain': dom, 'session_id': sid, 'message_id': norm_m['message_id'], 'message_time': norm_m['message_time']}
            try:
                occ_ms = int(_instant(norm_m).timestamp() * 1000)
            except Exception:
                occ_ms = epoch_ms_now()
            msha = hashlib.sha256(json.dumps(norm_m, sort_keys=True, ensure_ascii=False).encode('utf-8')).hexdigest()
            entries.append({
                'message_id': norm_m['message_id'],
                'immutable_sha256': msha,
                'domain': dom,
                'session_id': sid,
                'occurred_at_ms': occ_ms,
                'source_sequence': int(norm_m.get('source_sequence') or 0),
                'dispatch_payload': p_disp,
            })
        payload_sha = hashlib.sha256(raw_bytes or json.dumps(body, sort_keys=True, ensure_ascii=False).encode('utf-8')).hexdigest()
        try:
            prep_res = self.db_store.precheck_or_enqueue_qidian_batch(
                source_id=source_id,
                batch_id=batch_id,
                payload_sha256=payload_sha,
                status_meta={'client_running': True, 'logged_in': True, 'online': True, 'capture_status': 'webhook_ready', 'observed_at': now_utc},
                observed_iso=now_utc,
                msg_entries=entries,
                ingest_mode='async',
            )
        except StorageConflictError as ce:
            return 409, {'error': str(ce)}
        self._bg_coordinator.parse_wakeup.notify_all()
        return 202, {
            'accepted': True,
            'ingest_mode': 'async',
            'source_id': source_id,
            'batch_id': batch_id,
            'queued_messages': len(prep_res['to_dispatch']),
        }

    def receive_collector_messages(
        self,
        body: dict,
        *,
        authed_collector_id: str | None = None,
        header_collector_id: str | None = None,
        ingest_mode: str = 'sync',
    ) -> tuple[int, dict]:
        """POST /v1/collectors/messages：统一多采集端并发上报总控网关。

        同时兼容两类采集端报文：
        1. IM 事件流（单条 `post_type` 事件，或 `{"collector_id": "...", "events": [...]}`）；
        2. 标准化采集消息流（单条或 `{"collector_id": "...", "messages": [...]}`），由总控 `ParserMasterRouter`
           逐条裁决下发至 `bond_parser` 或 `repo_parser`，跨会话并发、同会话严格 FIFO 顺序执行。
        """
        raw_cid = str(body.get('collector_id') or body.get('source_id') or '').strip() or None
        hdr_cid = (header_collector_id or '').strip() or None
        if authed_collector_id:
            if (raw_cid and raw_cid != authed_collector_id) or (hdr_cid and hdr_cid != authed_collector_id):
                return 403, {'error': 'COLLECTOR_ID_MISMATCH'}
            eff_cid = authed_collector_id
        else:
            eff_cid = raw_cid or hdr_cid or 'collector-default'

        # 形态 A：IM 单条或批量 OneBot 事件
        if isinstance(body.get('events'), list) or 'post_type' in body:
            ev_list = body['events'] if isinstance(body.get('events'), list) else [body]
            if not ev_list:
                return 422, {'error': 'COLLECTOR_EVENTS_EMPTY'}
            acks = []
            bond_cnt = 0
            repo_cnt = 0
            for ev_item in ev_list:
                if not isinstance(ev_item, dict):
                    return 422, {'error': 'EVENT_OBJECT_REQUIRED'}
                ev_copy = dict(ev_item)
                ev_copy.setdefault('collector_id', eff_cid)
                if body.get('target_parser') and 'target_parser' not in ev_copy:
                    ev_copy['target_parser'] = body['target_parser']
                if body.get('domain') and 'domain' not in ev_copy:
                    ev_copy['domain'] = body['domain']
                ack = self.receive_im_event(
                    ev_copy,
                    authed_collector_id=authed_collector_id,
                    header_collector_id=eff_cid,
                )
                if ack.get('target_parser') == 'bond_parser':
                    bond_cnt += 1
                elif ack.get('target_parser') == 'repo_parser':
                    repo_cnt += 1
                acks.append(ack)
            if 'post_type' in body and not isinstance(body.get('events'), list):
                return 200, acks[0]
            return 200, {
                'accepted': True,
                'collector_id': eff_cid,
                'total_events': len(acks),
                'summary': {'bond_parser_count': bond_cnt, 'repo_parser_count': repo_cnt},
                'acks': acks,
            }

        # 形态 B：标准化采集端单条或批量消息
        eff_mode = str(ingest_mode or body.get('ingest_mode') or 'sync').strip().lower()
        if eff_mode not in ('sync', 'async'):
            return 422, {'error': 'COLLECTOR_INGEST_MODE_INVALID'}
        is_single = body.get('messages') is None
        raw_msgs = [body] if is_single else body.get('messages')
        if not isinstance(raw_msgs, list) or not raw_msgs:
            return 422, {'error': 'COLLECTOR_MESSAGES_EMPTY'}

        prepared: list[dict] = []
        decisions: list[dict] = []
        bond_cnt = 0
        repo_cnt = 0
        for idx, item in enumerate(raw_msgs, 1):
            if not isinstance(item, dict):
                return 422, {'error': f'INVALID_MESSAGE_AT_{idx}'}
            merged = dict(item)
            item_cid = str(merged.get('collector_id') or merged.get('source_id') or eff_cid).strip() or eff_cid
            if authed_collector_id and item_cid != authed_collector_id:
                return 403, {'error': 'COLLECTOR_ID_MISMATCH'}
            our_p = str(merged.get('our_party') or merged.get('source_account_id') or '').strip() or None
            peer_p = str(merged.get('counterparty') or merged.get('counterparty_name') or '').strip() or None
            sid_p = str(merged.get('session_id') or merged.get('conversation_id') or '').strip() or (
                build_session_pair_id(our_p, peer_p) if (our_p and peer_p) else None
            )
            dec = self.decide_parser_route(
                explicit_parser=merged.get('target_parser') or merged.get('parser') or body.get('target_parser'),
                explicit_domain=merged.get('domain') or body.get('domain'),
                collector_id=item_cid,
                source_id=item_cid,
                account_id=our_p,
                our_party=our_p,
                session_id=sid_p,
                conversation_id=str(merged.get('conversation_id') or sid_p or '') or None,
                group_id=str(merged.get('group_id') or '') or None,
                group_name=str(merged.get('group_name') or '') or None,
                peer_id=str(merged.get('peer_id') or '') or None,
                peer_name=peer_p,
                raw_text=str(merged.get('raw_text') if merged.get('raw_text') is not None else (merged.get('content') or '')),
                fallback_domain=None,
            )
            self.parser_router.record_dispatch(
                dec,
                protocol='collector_api',
                self_id=our_p,
                session_id=sid_p,
                message_id=str(merged.get('message_id') or ''),
            )
            if dec.target_parser == 'bond_parser':
                bond_cnt += 1
            else:
                repo_cnt += 1
            dec_dict = dec.to_dict()
            merged['domain'] = dec.domain
            merged['collector_id'] = item_cid
            merged['route_decision'] = dec_dict
            decisions.append(dec_dict)
            prepared.append(merged)

        if eff_mode == 'async':
            code, res_async = self._enqueue_prepared_messages(eff_cid, prepared, body)
            if code in (200, 202):
                res_async['collector_id'] = eff_cid
                res_async['summary'] = {'bond_parser_count': bond_cnt, 'repo_parser_count': repo_cnt}
                res_async['route_decisions'] = decisions
            return code, res_async

        if is_single:
            out_one = self.parse_message(prepared[0])
            return 200, out_one
        batch_out = self.parse_batch(prepared, default_domain=prepared[0]['domain'], reset_before=False)
        batch_out['collector_id'] = eff_cid
        batch_out['summary'] = {'bond_parser_count': bond_cnt, 'repo_parser_count': repo_cnt}
        return 200, batch_out
