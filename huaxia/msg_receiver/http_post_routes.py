"""msg_receiver HTTP POST 路由处理器（对外接入、测试台调试、工作流/身份/ES/下游配置）。"""

from __future__ import annotations

from collections import OrderedDict
from contextlib import nullcontext
import json
import os
from pathlib import Path
import urllib.parse

from huaxia.corpus_io import decode_uploaded_messages, parse_four_column_text
from huaxia.es_sync_fuzzy import validate_es_sync_dir
from huaxia.fuzzy_errors import log_fuzzy_error, match_error_response
from huaxia.integrations import verify_webhook_signature
from huaxia.media_store import FileUploadError
from huaxia.msg_receiver._facade import ROOT, facade_attr
from huaxia.msg_receiver.common import (
    ImAttachmentRollbackError,
    _PUBLIC_PATHS,
    apply_turn_review,
    persist_env_updates,
)
from huaxia.persistence import MessageIdConflictError, StorageConflictError
from huaxia.tester_jobs import ParseStoreUnavailable, SessionBusy

_MAX_JSON_BODY_BYTES = 16 * 1024 * 1024
_MAX_BATCH_BODY_BYTES = 32 * 1024 * 1024
_BATCH_JSON_PATHS = frozenset({
    '/v1/qidian/batches',
    '/v1/sessions/batch-parse',
    '/v1/messages/parse',
    '/v1/entities/es-sync',
    '/v1/tester/replay',
    '/v1/imports/parse-text',
    '/v1/imports/batch-text',
})


def _has_any_credential_header(headers) -> bool:
    """快速预判请求是否携带任何鉴权/签名头，在读取大请求体前拦截明显未授权请求。"""
    if headers is None:
        return False
    for key in ('Authorization', 'X-API-Key', 'X-Signature', 'X-Huaxia-Signature'):
        if (headers.get(key) or '').strip():
            return True
    for k, v in headers.items():
        if str(k).lower().startswith('x-qt-webhook-') and str(v or '').strip():
            return True
    return False


def _send_internal_error(handler, hub, path: str):
    rid = handler._request_id()
    hub.logger.exception('[ERROR] unhandled exception on %s request_id=%s', path, rid)
    return handler._send_json(500, {'error': 'INTERNAL_ERROR', 'request_id': rid})


def handle_post_request(
    self,
    *,
    hub,
    live,
    tester_private: bool,
    preset_map: dict,
    public_only,
    _replay_ready,
):
    parsed = urllib.parse.urlsplit(self.path)
    path = parsed.path
    qs = urllib.parse.parse_qs(parsed.query)
    if public_only() and path not in _PUBLIC_PATHS:
        return self._send_json(404, {'error': 'NOT_FOUND'})
    if tester_private:
        if not self._check_auth():
            return self._send_json(401, {'error': 'UNAUTHORIZED'})
        if path == '/v1/tester/replay' and getattr(hub, 'test_replays', None):
            body = self._read_json(max_bytes=_MAX_BATCH_BODY_BYTES)
            if body is not None:
                return self._send_json(*hub.test_replays.handle(body))
            return
        if path in ('/v1/tester/live/mode', '/v1/tester/live/resolve'):
            if not live:
                return self._send_json(503, {'error': 'LIVE_NOT_CONFIGURED'})
            body = self._read_json()
            if body is not None:
                fn = live.resolve if path.endswith('/resolve') else live.inbox.switch
                return self._send_json(*fn(body))
            return
        if path not in (
            '/v1/messages/parse', '/v1/sessions/reset', '/v1/sessions/batch-parse',
            '/v1/workflows/config', '/v1/workflows/probe',
            '/v1/identity/config', '/v1/config/own-identity',
            '/v1/entities/fuzzy-match',
            '/v1/entities/es-sync', '/v1/entities/es-sync-upload', '/v1/entities/db-probe',
            '/v1/entities/es-config',
        ):
            return self._send_json(404, {'error': 'NOT_FOUND'})

    # 0. 异步复核结果回写接口（POST /v1/internal/review-flags，支持 HMAC 签名或管理员 Bearer Token）
    if path == '/v1/internal/review-flags':
        raw_rf = self._read_raw_body(allow_empty=False)
        if raw_rf is None:
            return
        cb_secret = (os.environ.get('REVIEW_CALLBACK_SECRET') or '').strip()
        authed_rf = False
        if cb_secret:
            ts_h = (self.headers.get('X-Huaxia-Timestamp') or '').strip()
            sig_h = (self.headers.get('X-Huaxia-Signature') or '').strip().lower()
            if ts_h and sig_h:
                # 兼容旧复核回调的裸摘要，与采集端执行相同的有效期检查。
                if not sig_h.startswith('sha256='):
                    sig_h = 'sha256=' + sig_h
                authed_rf, _ = verify_webhook_signature(cb_secret, raw_rf, ts_h, sig_h)
        elif self._check_auth():
            authed_rf = True
        if not authed_rf:
            return self._send_json(401, {'error': 'UNAUTHORIZED'})
        body_rf = self._parse_json_bytes(raw_rf)
        if body_rf is None:
            return
        ok_upd = False
        dom_rf = str(body_rf.get('domain') or 'spot_bond')
        sid_rf = str(body_rf.get('session_id') or '')
        ep_rf = str(body_rf.get('session_epoch') or '')
        mid_rf = str(body_rf.get('message_id') or '')
        flags_rf = [f for f in (body_rf.get('flags') or []) if isinstance(f, dict)]
        st_rf = str(body_rf.get('status') or 'done')
        if hub.db_store is not None and sid_rf and mid_rf:
            ok_upd = hub.db_store.update_review_flags(
                domain=dom_rf,
                session_id=sid_rf,
                session_epoch=ep_rf,
                message_id=mid_rf,
                flags=flags_rf,
                status=st_rf,
            )
        with hub._hold_existing_session_ref(dom_rf, sid_rf) as mem_sess:
            if mem_sess is not None:
                with mem_sess['lock']:
                    replace_rf = bool(body_rf.get('replace')) or (not flags_rf and st_rf in ('cleared', 'clean', 'resolved'))
                    for tr in mem_sess.get('turns') or []:
                        if (tr.get('message') or {}).get('message_id') == mid_rf:
                            base_flags = [] if replace_rf else list(tr.get('risk_flags') or [])
                            merged_flags: OrderedDict[tuple[str, str, str, str], dict] = OrderedDict()
                            for item in [*base_flags, *flags_rf]:
                                if not isinstance(item, dict):
                                    continue
                                sig = (
                                    str(item.get('source') or 'F-D'),
                                    str(item.get('code') or ''),
                                    str(item.get('field') or ''),
                                    str(item.get('target_ref') or ''),
                                )
                                merged_flags[sig] = item
                            final_flags = list(merged_flags.values())
                            facade_attr('apply_turn_review', apply_turn_review)(tr, final_flags, st_rf)
                            ok_upd = True
        return self._send_json(200 if ok_upd else 404, {'updated': ok_upd, 'message_id': mid_rf})

    # 1. 上游通用 Webhook 接入（允许使用 HMAC 签名鉴权或 Bearer Token；先验签再解析 JSON）
    if path == '/v1/integrations/webhook/messages':
        if not hub.upstream_webhook_secret and not self._check_auth():
            self.close_connection = True
            return self._send_json(401, {'error': 'UNAUTHORIZED'})
        ts_hdr = self.headers.get('X-Huaxia-Timestamp')
        sig_hdr = self.headers.get('X-Huaxia-Signature')
        if hub.upstream_webhook_secret and (not (ts_hdr or '').strip() or not (sig_hdr or '').strip()):
            self.close_connection = True
            return self._send_json(401, {'error': 'WEBHOOK_SIGNATURE_MISSING'})
        raw_wh = self._read_raw_body(allow_empty=False, max_bytes=_MAX_BATCH_BODY_BYTES)
        if raw_wh is None:
            return
        if hub.upstream_webhook_secret:
            ok_sig, sig_err = verify_webhook_signature(hub.upstream_webhook_secret, raw_wh, ts_hdr, sig_hdr)
            if not ok_sig:
                return self._send_json(401, {'error': sig_err})
        body_wh = self._parse_json_bytes(raw_wh)
        if body_wh is None:
            return
        mode_q = ((qs.get('mode') or [''])[0]).strip().lower() or None
        try:
            w_code, w_obj = hub.receive_webhook_messages(
                body_wh,
                raw_bytes=raw_wh,
                timestamp_hdr=ts_hdr,
                signature_hdr=sig_hdr,
                ingest_mode=mode_q or str(body_wh.get('ingest_mode') or 'sync'),
            )
            return self._send_json(w_code, w_obj)
        except (ValueError, FileNotFoundError) as ve:
            return self._send_json(422, {'error': str(ve)})
        except Exception:
            return _send_internal_error(self, hub, path)

    # 2. 对外多采集端接口：外部 IM 采集端的单条消息事件、对话附件转存（支持采集端独立密钥/签名或全局密钥）
    if path in _PUBLIC_PATHS:
        if self._production_auth_configured() and not _has_any_credential_header(self.headers):
            self.close_connection = True
            return self._send_json(401, {'error': 'UNAUTHORIZED'})
        if path == '/v1/files':
            file_limit = int(getattr(getattr(hub, 'media_store', None), 'max_bytes', 100 * 1024 * 1024) or (100 * 1024 * 1024)) + 4 * 1024 * 1024
        else:
            file_limit = _MAX_JSON_BODY_BYTES
        raw_pub = self._read_raw_body(allow_empty=False, max_bytes=file_limit)
        if raw_pub is None:
            return
        try:
            app_id = live.qtrade_source(self.headers, raw_pub, self.path) if (
                live and path == '/v1/messages') else ''
        except PermissionError:
            return self._send_json(401, {'error': 'UNAUTHORIZED'})
        if app_id:
            ok_pub, authed_cid, pub_err = True, app_id, None
        else:
            ok_pub, authed_cid, pub_err = self._authenticate_public(raw_pub)
        if not ok_pub:
            err_code = 403 if pub_err == 'COLLECTOR_ID_MISMATCH' else 401
            return self._send_json(err_code, {'error': pub_err or 'UNAUTHORIZED'})
        try:
            if live and authed_cid in live.collectors and not app_id:
                # 专用联测席位不接受仅凭全局令牌或报文字段指定身份。
                bound = self._authenticate_public(raw_pub, dedicated=True)
                if not hub.parser_router.has_collector_credentials() or not bound[0] or bound[1] != authed_cid:
                    raise PermissionError('LIVE_COLLECTOR_AUTH_REQUIRED')
            if path == '/v1/files':
                hdr_dict = {k: v for k, v in self.headers.items()}
                if live and authed_cid in live.collectors:
                    return self._send_json(200, live.receive_file(
                        authed_cid, self.headers.get('Content-Type') or '', raw_pub, qs, hdr_dict))
                return self._send_json(
                    200,
                    hub.receive_im_file(self.headers.get('Content-Type') or '', raw_pub, qs, headers=hdr_dict),
                )
            body_pub = self._parse_json_bytes(raw_pub)
            if body_pub is None:
                return
            if live and live.belongs(authed_cid, body_pub):
                parse_live = qs.get('parse', ['1'])[0].strip().lower() not in ('0', 'false', 'no')
                return self._send_json(*live.receive(authed_cid, body_pub, parse=parse_live))
            raw_pt = body_pub.get('post_type')
            if raw_pt is None or not isinstance(raw_pt, str) or not raw_pt.strip():
                return self._send_json(422, {'error': 'POST_TYPE_REQUIRED'})
            pt = raw_pt.strip()
            if pt in ('meta_event', 'notice', 'request'):
                return self._send_json(200, {'accepted': True, 'ignored': True, 'post_type': pt})
            if pt not in ('message', 'message_sent'):
                return self._send_json(422, {'error': 'POST_TYPE_INVALID'})
            if body_pub.get('message_seq') is None:
                parse_q = ((qs.get('parse') or ['1'])[0]).strip().lower() not in ('0', 'false', 'no')
                m_code, m_obj = hub.receive_collector_raw_message(
                    body_pub,
                    authed_source_id=authed_cid,
                    parse=parse_q,
                    manual_simulation=qs.get('parse') == ['1'] and self._local_manual_simulation(authed_cid),
                )
                return self._send_json(m_code, m_obj)
            return self._send_json(
                200,
                hub.receive_im_event(
                    body_pub,
                    authed_collector_id=authed_cid,
                    header_collector_id=self.headers.get('X-Huaxia-Collector-Id'),
                ),
            )
        except PermissionError as pe:
            return self._send_json(403, {'error': str(pe)})
        except FileUploadError as fe:
            return self._send_json(fe.status, fe.payload if fe.payload is not None else {'error': str(fe)})
        except ImAttachmentRollbackError as rbe:
            return self._send_json(rbe.status, rbe.payload)
        except MessageIdConflictError:
            return self._send_json(409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'})
        except StorageConflictError:
            return self._send_json(503, {'error': 'INGRESS_BUSY', 'retryable': True})
        except ValueError as ve:
            return self._send_json(422, {'error': str(ve)})
        except Exception:
            # 对外接口经互联网暴露：不回显异常原文（可能含库地址/路径），详情只写日志，凭 request_id 关联
            rid = self._request_id()
            hub.logger.exception('[ERROR] unhandled exception on %s request_id=%s', path, rid)
            return self._send_json(500, {'error': 'INTERNAL_ERROR', 'retryable': True, 'request_id': rid})

    # 2b. 统一多采集端并发上报网关 POST /v1/collectors/messages（同时支持各采集端专属 API Key/签名或管理员 Token）
    if path == '/v1/collectors/messages':
        if self._production_auth_configured() and not _has_any_credential_header(self.headers):
            self.close_connection = True
            return self._send_json(401, {'error': 'UNAUTHORIZED'})
        raw_cm = self._read_raw_body(allow_empty=False, max_bytes=_MAX_BATCH_BODY_BYTES)
        if raw_cm is None:
            return
        ok_cm, authed_cid, cm_err = self._authenticate_public(raw_cm)
        if not ok_cm:
            if cm_err == 'COLLECTOR_ID_MISMATCH':
                return self._send_json(403, {'error': 'COLLECTOR_ID_MISMATCH'})
            if self._check_auth():
                ok_cm, authed_cid, cm_err = True, None, None
            else:
                return self._send_json(401, {'error': cm_err or 'UNAUTHORIZED'})
        body_cm = self._parse_json_bytes(raw_cm)
        if body_cm is None:
            return
        mode_q = ((qs.get('mode') or [''])[0]).strip().lower() or None
        try:
            c_code, c_obj = hub.receive_collector_messages(
                body_cm,
                authed_collector_id=authed_cid,
                header_collector_id=self.headers.get('X-Huaxia-Collector-Id'),
                ingest_mode=mode_q or str(body_cm.get('ingest_mode') or 'sync'),
            )
            return self._send_json(c_code, c_obj)
        except PermissionError as pe:
            return self._send_json(403, {'error': str(pe)})
        except ImAttachmentRollbackError as rbe:
            return self._send_json(rbe.status, rbe.payload)
        except MessageIdConflictError:
            return self._send_json(409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'})
        except ValueError as ve:
            return self._send_json(422, {'error': str(ve)})
        except Exception:
            return _send_internal_error(self, hub, path)

    # 3. 企点批次与实体模糊匹配支持多席位专属密钥鉴权（内部路由）
    allow_src_tok = path in ('/v1/qidian/batches', '/v1/entities/fuzzy-match', '/v1/es/fuzzy-match')
    authed, bound_source = self._authenticate(allow_source_token=allow_src_tok)
    if not authed:
        return self._send_json(401, {'error': 'UNAUTHORIZED'})

    if not public_only() and path == '/v1/tester/replay' and getattr(hub, 'test_replays', None):
        if not self._check_auth():
            return self._send_json(401, {'error': 'UNAUTHORIZED'})
        body = self._read_json(max_bytes=_MAX_BATCH_BODY_BYTES)
        if body is not None:
            return self._send_json(*hub.test_replays.handle(body))
        return

    if path == '/v1/mq/drain' or (path.startswith('/v1/mq/messages/') and path.endswith('/retry')):
        raw_mq_opt = self._read_raw_body(allow_empty=True)
        if raw_mq_opt is None:
            return
        body_mq_opt = self._parse_json_bytes(raw_mq_opt) if raw_mq_opt else {}
        if body_mq_opt is None:
            return
        if path == '/v1/mq/drain':
            return self._send_json(200, hub.mq_publisher.drain(max_items=int(body_mq_opt.get('max_items') or 100)))
        mq_id = urllib.parse.unquote(path[len('/v1/mq/messages/') : -len('/retry')].strip('/'))
        confirm_unknown = bool(body_mq_opt.get('confirm_unknown'))
        retried_mq = hub.mq_publisher.retry_by_id(mq_id, confirm_unknown=confirm_unknown)
        if retried_mq is None:
            return self._send_json(404, {'error': 'MQ_MESSAGE_NOT_FOUND'})
        if retried_mq.get('status') == 'outcome_unknown' and not confirm_unknown:
            return self._send_json(
                409,
                {
                    'retried': False,
                    'status': 'outcome_unknown',
                    'error': 'OUTCOME_UNKNOWN_CONFIRM_REQUIRED',
                    'mq_message': retried_mq,
                },
            )
        return self._send_json(200, {'retried': True, 'mq_message': retried_mq})

    if path == '/v1/entities/es-sync-upload':
        raw_bin = self._read_raw_body(allow_empty=False, max_bytes=_MAX_BATCH_BODY_BYTES)
        if raw_bin is None:
            return
        fname = (qs.get('filename') or ['upload.zip'])[0]
        replace_t = ((qs.get('replace_type') or ['1'])[0]) != '0'
        push_rem = ((qs.get('push_remote') or ['1'])[0]) != '0'
        ok_pres = ((qs.get('ok_present') or ['0'])[0]) == '1'
        is_zip = fname.lower().endswith('.zip') or raw_bin[:4] == b'PK\x03\x04'
        upload_item: dict = {'filename': fname, 'content': raw_bin}
        if not is_zip:
            upload_item['ok_file_present'] = ok_pres
        enforce_ok = True if hub.es_service.require_ok_file else None
        try:
            sync_res = hub.es_service.sync_files_payload(
                [upload_item],
                replace_type=replace_t,
                push_remote=push_rem,
                enforce_ok_file=enforce_ok,
            )
            return self._send_json(200, sync_res)
        except (ValueError, FileNotFoundError) as ve:
            return self._send_json(422, {'error': str(ve)})
        except Exception:
            return _send_internal_error(self, hub, path)

    if path in ('/v1/imports/parse-file', '/v1/imports/batch-file'):
        raw_file = self._read_raw_body(allow_empty=False, max_bytes=_MAX_BATCH_BODY_BYTES)
        if raw_file is None:
            return
        fname = (qs.get('filename') or [''])[0]
        try:
            dom = ((qs.get('domain') or ['spot_bond'])[0]).strip() or 'spot_bond'
            msgs = decode_uploaded_messages(fname, raw_file, domain=dom, identity_profile=hub._own_identity_profile)
            if path == '/v1/imports/parse-file':
                return self._send_json(200, {'messages': msgs, 'count': len(msgs)})
            reset_before = ((qs.get('reset') or ['1'])[0]) == '1'
            out = hub.parse_batch(msgs, default_domain=dom, reset_before=reset_before)
            return self._send_json(200, out)
        except ValueError as ve:
            return self._send_json(422, {'error': str(ve)})
        except Exception:
            return _send_internal_error(self, hub, path)

    if path in ('/v1/deliveries/drain', '/v1/qidian/drain') or (
        path.startswith('/v1/deliveries/') and path.endswith('/retry')
    ):
        raw_opt = self._read_raw_body(allow_empty=True, max_bytes=_MAX_JSON_BODY_BYTES)
        if raw_opt is None:
            return
        body_opt = self._parse_json_bytes(raw_opt) if raw_opt else {}
        if body_opt is None:
            return
        try:
            if path == '/v1/deliveries/drain':
                cnt = hub._bg_coordinator.drain_deliver(max_items=int(body_opt.get('max_items') or 100))
                return self._send_json(200, {'drained': cnt, 'stats': hub.pusher.stats_snapshot()})
            if path == '/v1/qidian/drain':
                res_d = hub.drain_async_queues(max_items=int(body_opt.get('max_items') or 200))
                return self._send_json(200, res_d)
            did = urllib.parse.unquote(path[len('/v1/deliveries/') : -len('/retry')].strip('/'))
            retried = hub.pusher.retry_delivery_by_id(did)
            if retried is None:
                return self._send_json(404, {'error': 'DELIVERY_NOT_FOUND'})
            return self._send_json(200, {'retried': True, 'delivery': retried})
        except StorageConflictError as ce:
            return self._send_json(409, {'error': str(ce) or 'DELIVERY_ALREADY_DELIVERED'})
        except ValueError as ve:
            return self._send_json(422, {'error': str(ve)})

    body = self._read_json(max_bytes=_MAX_BATCH_BODY_BYTES if path in _BATCH_JSON_PATHS else _MAX_JSON_BODY_BYTES)
    if body is None:
        return
    try:
        if path == '/v1/qidian/batches':
            mode_q = ((qs.get('mode') or [''])[0]).strip().lower() or None
            q_code, q_obj, q_hdrs = hub.receive_qidian_batch(
                body,
                authed_source_id=bound_source,
                ingest_mode=mode_q,
            )
            return self._send_json(q_code, q_obj, extra_headers=q_hdrs)
        if path == '/v1/qidian/sources/routing':
            return self._send_json(200, hub.update_source_routing(body))
        if path == '/v1/router/config':
            return self._send_json(200, hub.update_router_config(body))
        if path == '/v1/router/decide':
            dec = hub.decide_parser_route(
                explicit_parser=body.get('target_parser') or body.get('parser'),
                explicit_domain=body.get('domain'),
                collector_id=body.get('collector_id'),
                source_id=body.get('source_id'),
                account_id=body.get('account_id') or body.get('self_id'),
                our_party=body.get('our_party'),
                session_id=body.get('session_id'),
                conversation_id=body.get('conversation_id'),
                group_id=body.get('group_id'),
                group_name=body.get('group_name'),
                peer_id=body.get('peer_id'),
                peer_name=body.get('peer_name') or body.get('counterparty'),
                raw_text=body.get('raw_text') or body.get('content'),
                fallback_domain=body.get('fallback_domain'),
            )
            return self._send_json(200, dec.to_dict())
        if path in ('/v1/imports/parse-text', '/v1/imports/batch-text'):
            msgs = parse_four_column_text(body.get('text') or '', domain=body.get('domain') or 'spot_bond',
                                          identity_profile=hub._own_identity_profile)
            if path == '/v1/imports/parse-text':
                return self._send_json(200, {'messages': msgs, 'count': len(msgs)})
            out = hub.parse_batch(
                msgs,
                default_domain=str(body.get('domain') or 'spot_bond'),
                reset_before=bool(body.get('reset_before', True)),
            )
            return self._send_json(200, out)
        if path == '/v1/presets/run':
            pid = str(body.get('preset_id') or '')
            if pid not in preset_map:
                return self._send_json(404, {'error': f'UNKNOWN_PRESET:{pid}'})
            dom, msgs = preset_map[pid]
            out = hub.parse_batch(msgs, default_domain=dom, reset_before=True)
            return self._send_json(200, {'domain': dom, 'preset_id': pid, 'batch': out})
        if path == '/v1/messages/parse':
            asynchronous = qs.get('async') == ['1']
            if asynchronous or (body.get('domain') in ('spot_bond', 'money_market')
                                and body.get('session_id') and body.get('message_id')):
                code, result = hub.tester_jobs.submit(body, wait=not asynchronous)
                return self._send_json(code, result)
            out = hub.parse_message(body)
            return self._send_json(200, out)
        if path == '/v1/sessions/batch-parse':
            out = hub.parse_batch(
                body.get('messages') or [],
                default_domain=str(body.get('domain') or 'spot_bond'),
                default_session_id=body.get('session_id'),
                reset_before=bool(body.get('reset_before', False)),
            )
            return self._send_json(200, out)
        if path == '/v1/sessions/reset':
            dom = str(body.get('domain') or 'spot_bond')
            sid = str(body.get('session_id') or '')
            purge = bool(body.get('purge', False))
            removed = hub.reset_session(dom, sid, purge=purge)
            return self._send_json(200, {'reset': True, 'purged': purge, 'existed': removed, 'domain': dom, 'session_id': sid})
        if path == '/v1/downstream/config':
            urls = hub.pusher.update_endpoints(
                inquiry_url=body.get('inquiry_url'),
                deal_url=body.get('deal_url'),
                batch_quote_url=body.get('batch_quote_url'),
                money_result_url=body.get('money_result_url'),
            )
            if hub.db_store is not None:
                hub.db_store.save_config('downstream_endpoints', urls)
            return self._send_json(200, {'updated': True, 'endpoints': urls})
        if path == '/v1/workflows/config':
            snap = hub.update_workflows_config(body)
            headers = {'X-Huaxia-Tester-Replay': '1'} if _replay_ready() else None
            return self._send_json(200, {'updated': True, **snap}, headers)
        if path in ('/v1/identity/config', '/v1/config/own-identity'):
            snap = hub.update_own_identity(body)
            headers = {'X-Huaxia-Tester-Replay': '1'} if _replay_ready() else None
            return self._send_json(200, {'updated': True, **snap}, headers)
        if path == '/v1/workflows/probe':
            probe_res = hub.probe_workflow(body)
            return self._send_json(200, probe_res)
        if path in ('/v1/entities/fuzzy-match', '/v1/es/fuzzy-match'):
            try:
                use_biz = tester_private and body.get('business_lookup') is True
                borrow_cm = (
                    hub.borrow_business_es()
                    if (use_biz and callable(getattr(hub, 'borrow_business_es', None)))
                    else nullcontext(hub.business_es_service if use_biz else hub.es_service)
                )
                with borrow_cm as service:
                    if hasattr(service, 'fuzzy_match_cached'):
                        match_res = service.fuzzy_match_cached(body, respect_circuit_breaker=True)
                    else:
                        match_res = service.fuzzy_match(body)
            except Exception as exc:
                code, data = match_error_response(exc, request_id=self._request_id())
                if code >= 500:
                    log_fuzzy_error(hub.logger, exc, data)
                return self._send_json(code, data)
            return self._send_json(200, match_res)
        if path == '/v1/entities/es-sync':
            req_ok = (
                bool(body['require_ok_file'])
                if 'require_ok_file' in body and body['require_ok_file'] is not None
                else hub.es_service.require_ok_file
            )
            if isinstance(body.get('files'), list) and body['files']:
                sync_res = hub.es_service.sync_files_payload(
                    body['files'],
                    replace_type=bool(body.get('replace_type', True)),
                    push_remote=bool(body.get('push_remote', True)),
                    enforce_ok_file=True if req_ok else None,
                )
            elif body.get('mode') == 'database' or (
                body.get('mode') is None
                and not body.get('sync_dir')
                and hub.es_service.source_mode in ('db_schedule', 'db_direct')
            ):
                sync_res = hub.es_service.sync_from_database(
                    push_remote=bool(body.get('push_remote', True)),
                    force_refresh=True,
                )
            elif body.get('mode') == 'samples':
                sample_dir = ROOT / 'datasets' / 'es_sync_samples'
                sync_res = hub.es_service.sync_from_directory(sample_dir, push_remote=bool(body.get('push_remote', True)))
            elif body.get('mode') == 'benchmark':
                bench_dir = ROOT / 'datasets' / 'public_financial_fuzzy_benchmark'
                sync_res = hub.es_service.sync_from_directory(bench_dir, push_remote=bool(body.get('push_remote', True)))
            else:
                raw_sdir_in = body.get('sync_dir')
                if raw_sdir_in is not None and str(raw_sdir_in) != '':
                    if any(ch in str(raw_sdir_in) for ch in ('\x00', '\r', '\n')):
                        raise ValueError('ES_SYNC_DIR_FORBIDDEN')
                    raw_sdir = str(raw_sdir_in).strip()
                    sdir = validate_es_sync_dir(raw_sdir, base_root=ROOT) if raw_sdir else None
                else:
                    sdir = None
                sdate = (body.get('sync_date') or '').strip() or None
                sync_res = hub.es_service.sync_from_directory(
                    sdir,
                    target_date=sdate,
                    push_remote=bool(body.get('push_remote', True)),
                    require_ok_file=req_ok,
                )
            return self._send_json(200, sync_res)
        if path == '/v1/entities/db-probe':
            config = body.get('master_db')
            if config is not None and not isinstance(config, dict):
                return self._send_json(422, {'error': 'MASTER_DB_CONFIG_INVALID'})
            tmp_db = hub.es_service.db_source.copy_for_probe(config)
            try:
                probe_res = tmp_db.probe_connection()
            except Exception as exc:
                hub.logger.warning('[DB] master data probe failed: %s', type(exc).__name__)
                return self._send_json(422, {'error': 'MASTER_DB_PROBE_FAILED'})
            return self._send_json(200, probe_res)
        if path == '/v1/entities/es-config':
            raw_cfg_dir = body.get('sync_dir')
            resolved_cfg_dir: Path | str | None = None
            if raw_cfg_dir is not None:
                s_raw = str(raw_cfg_dir)
                if any(ch in s_raw for ch in ('\x00', '\r', '\n')):
                    raise ValueError('ES_SYNC_DIR_FORBIDDEN')
                s_cfg = s_raw.strip()
                resolved_cfg_dir = validate_es_sync_dir(s_cfg, base_root=ROOT) if s_cfg else ''
            snap = hub.es_service.update_config(
                es_base_url=body.get('es_base_url'),
                es_index=body.get('es_index'),
                es_api_key=body.get('es_api_key'),
                sync_dir=resolved_cfg_dir,
                sync_schedule=body.get('sync_schedule'),
                require_ok_file=body.get('require_ok_file'),
                source_mode=body.get('source_mode'),
                master_db=body.get('master_db') if isinstance(body.get('master_db'), dict) else None,
            )
            if body.get('source_mode') is not None and hasattr(hub, 'refresh_business_es'):
                # 管理台切到 db_direct 等来源后，解析主链的业务只读源同步切换。
                hub.refresh_business_es()
            if hub.db_store is not None and (body.get('source_mode') is not None or isinstance(body.get('master_db'), dict)):
                saved_db_cfg = hub.es_service.db_source.public_config_snapshot()
                saved_db_cfg.pop('password_masked', None)
                saved_db_cfg.pop('password_configured', None)
                saved_db_cfg.pop('configured', None)
                hub.db_store.save_config('master_data_fuzzy_config', {
                    'source_mode': hub.es_service.source_mode,
                    'master_db': saved_db_cfg,
                })
            if body.get('persist_env') and hub.env_file_path:
                raw_dir_to_save = str(raw_cfg_dir).strip() if raw_cfg_dir is not None else str(hub.es_service.sync_dir or '')
                env_updates = {
                    'MASTER_DATA_SOURCE_MODE': hub.es_service.source_mode,
                    'MASTER_DB_DIALECT': hub.es_service.db_source.dialect,
                    'MASTER_DB_HOST': hub.es_service.db_source.host,
                    'MASTER_DB_PORT': str(hub.es_service.db_source.port),
                    'MASTER_DB_DATABASE': hub.es_service.db_source.database,
                    'MASTER_DB_SERVICE_NAME': hub.es_service.db_source.service_name,
                    'MASTER_DB_SID': hub.es_service.db_source.sid,
                    'MASTER_DB_USER': hub.es_service.db_source.user,
                    'MASTER_DB_INCLUDE_INACTIVE': 'true' if hub.es_service.db_source.include_inactive else 'false',
                    'MASTER_DB_CACHE_TTL_SECONDS': str(hub.es_service.db_source.cache_ttl_seconds),
                    'MASTER_DB_TABLES_JSON': json.dumps(hub.es_service.db_source.table_mappings, ensure_ascii=False),
                    'ES_SYNC_DIR': raw_dir_to_save,
                    'ES_SYNC_SCHEDULE': snap.get('sync_scheduler', {}).get('schedule_raw', ''),
                    'ES_SYNC_REQUIRE_OK': 'true' if hub.es_service.require_ok_file else 'false',
                    'ES_BASE_URL': hub.es_service.es_base_url,
                    'ES_INDEX': hub.es_service.es_index,
                    'ES_API_KEY': hub.es_service.es_api_key,
                }
                env_updates['MASTER_DB_PASSWORD'] = hub.es_service.db_source.password
                env_updates['MASTER_DB_SQLITE_PATH'] = hub.es_service.db_source.sqlite_path
                facade_attr('persist_env_updates', persist_env_updates)(hub.env_file_path, env_updates)
            return self._send_json(200, {'updated': True, **snap})
    except SessionBusy:
        return self._send_json(409, {'error': 'SESSION_BUSY'})
    except ParseStoreUnavailable:
        return self._send_json(503, {'status': 'unknown', 'error': 'PARSE_STATUS_UNAVAILABLE'})
    except (ValueError, FileNotFoundError) as ve:
        return self._send_json(422, {'error': str(ve)})
    except Exception:
        return _send_internal_error(self, hub, path)
    return self._send_json(404, {'error': 'NOT_FOUND'})
