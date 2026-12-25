"""现券三路下游（询价/成交/批量报价）及资金结果 Outbox 推送器。"""

from __future__ import annotations

from collections import Counter, deque
import hashlib
import json
import logging
import ssl
import threading
import time
import urllib.error
import urllib.request

from huaxia.es_sync_fuzzy import NoRedirectHandler, validate_outbound_http_url
from huaxia.integrations import sign_webhook_payload
from huaxia.msg_receiver._facade import facade_attr
from huaxia.msg_receiver.common import utc_now_iso
from huaxia.msg_receiver.ui_views import _format_spot_deal_info, _format_spot_inquiry_summary
from huaxia.persistence import StorageConflictError, UnifiedRelationalStore, epoch_ms_now
from huaxia.spot_bond_context import is_market_quote_intent


class ThreeRouteDownstreamPusher:
    """【现券三路 + 可选资金出站】事务级 Outbox 下游推送器（支持持久化退避重试、HMAC 报文签名与死信手工重推）。

    业务域隔离契约：
    - 现券（spot_bond）对应三路独立接口：① 询价接口 (`inquiry`) / ② 成交接口 (`deal`) / ③ 批量报价接口 (`batch_quote`)；
    - 资金（money_market）严格不触发上述现券三路接口；仅当显式配置 `money_result_url` (`DOWNSTREAM_MONEY_URL`) 时，
      才向独立的 `money_result` (`huaxia.results.v1`) 路由投递。
    """

    def __init__(
        self,
        *,
        inquiry_url: str | None = None,
        deal_url: str | None = None,
        batch_quote_url: str | None = None,
        money_result_url: str | None = None,
        api_key: str | None = None,
        signing_secret: str | None = None,
        timeout: int = 10,
        max_attempts: int = 8,
        retry_base_ms: int = 1500,
        ca_file: str | None = None,
        db_store: UnifiedRelationalStore | None = None,
        on_retry_queued=None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.urls = {
            'inquiry': validate_outbound_http_url(inquiry_url, allow_empty=True) or None,
            'deal': validate_outbound_http_url(deal_url, allow_empty=True) or None,
            'batch_quote': validate_outbound_http_url(batch_quote_url, allow_empty=True) or None,
        }
        self.money_result_url = validate_outbound_http_url(money_result_url, allow_empty=True) or None
        self.api_key = (api_key or 'huaxia-downstream-token').strip()
        self.signing_secret = (signing_secret or '').strip() or None
        self.timeout = int(timeout)
        self.max_attempts = max(1, int(max_attempts))
        self.retry_base_ms = max(100, int(retry_base_ms))
        self.ca_file = (ca_file or '').strip() or None
        self.db_store = db_store
        self.on_retry_queued = on_retry_queued
        self.logger = logger or logging.getLogger('huaxia.msg_receiver')
        self._local = threading.local()
        self._ssl_ctx_lock = threading.Lock()
        self._ssl_ctx: ssl.SSLContext | None = None
        self._audit_lock = threading.Lock()
        self._audit_log: deque[dict] = deque(maxlen=1000)
        self._stats = Counter()

    def _resolve_route_url(self, route: str) -> str | None:
        if route == 'money_result':
            return self.money_result_url
        return self.urls.get(route)

    def all_endpoints(self) -> dict[str, str | None]:
        out = dict(self.urls)
        if self.money_result_url is not None:
            out['money_result'] = self.money_result_url
        return out

    def update_endpoints(
        self,
        *,
        inquiry_url: str | None = None,
        deal_url: str | None = None,
        batch_quote_url: str | None = None,
        money_result_url: str | None = None,
    ) -> dict:
        val_inq = validate_outbound_http_url(inquiry_url, allow_empty=True) if inquiry_url is not None else None
        val_deal = validate_outbound_http_url(deal_url, allow_empty=True) if deal_url is not None else None
        val_bq = validate_outbound_http_url(batch_quote_url, allow_empty=True) if batch_quote_url is not None else None
        val_mm = validate_outbound_http_url(money_result_url, allow_empty=True) if money_result_url is not None else None
        if inquiry_url is not None:
            self.urls['inquiry'] = val_inq or None
        if deal_url is not None:
            self.urls['deal'] = val_deal or None
        if batch_quote_url is not None:
            self.urls['batch_quote'] = val_bq or None
        if money_result_url is not None:
            self.money_result_url = val_mm or None
        return self.all_endpoints()

    def _get_ssl_context(self) -> ssl.SSLContext:
        ctx = self._ssl_ctx
        if ctx is None:
            with self._ssl_ctx_lock:
                ctx = self._ssl_ctx
                if ctx is None:
                    ctx = ssl.create_default_context(cafile=self.ca_file)
                    self._ssl_ctx = ctx
        return ctx

    def _opener(self):
        op = getattr(self._local, 'opener', None)
        if op is None:
            op = facade_attr('urllib', urllib).request.build_opener(
                urllib.request.ProxyHandler({}),
                NoRedirectHandler(),
                urllib.request.HTTPSHandler(context=self._get_ssl_context()),
            )
            self._local.opener = op
        return op

    def _make_delivery_id(
        self,
        route: str,
        session_id: str,
        message_id: str,
        *,
        session_epoch: str | None = None,
        item_key: str | None = None,
    ) -> str:
        raw = f'huaxia.{route}.v1|{session_id}|{message_id}'
        if session_epoch:
            raw += f'|ep:{session_epoch}'
        if item_key:
            raw += f'|it:{item_key}'
        return hashlib.sha256(raw.encode('utf-8')).hexdigest()[:32]

    def build_route_payloads(
        self,
        domain: str,
        session_id: str,
        message: dict,
        result: dict,
        ui_view: dict,
        *,
        session_epoch: str | None = None,
    ) -> list[tuple[str, dict]]:
        """根据单条消息解析产出判定触发的下游路由：
        - 现券（spot_bond）：触发三路接口（inquiry / deal / batch_quote）；
        - 资金（money_market）：严格不触发任何现券三路接口；仅当显式配置 `money_result_url` 时触发独立 `money_result` 路由。
        """
        if result.get('processing_status') == 'security_blocked':
            return []
        if domain == 'money_market':
            if not self.money_result_url:
                return []
            mid = message.get('message_id') or ''
            now_s = utc_now_iso()
            did = self._make_delivery_id('money_result', session_id, mid, session_epoch=session_epoch)
            public_res = {k: v for k, v in result.items() if k != 'state'}
            return [(
                'money_result',
                {
                    'protocol': 'huaxia.results.v1',
                    'delivery_id': did,
                    'route': 'money_result',
                    'route_cn': '资金解析结果接口',
                    'domain': 'money_market',
                    'session_id': session_id,
                    'message_id': mid,
                    'pushed_at': now_s,
                    'inquiry_id': ui_view.get('inquiry_id') or '',
                    'inquiry_status': ui_view.get('inquiry_status') or '',
                    'intent_codes': ui_view.get('intent_codes') or [],
                    'result': public_res,
                },
            )]
        if domain != 'spot_bond':
            return []

        mid = message.get('message_id') or ''
        now_s = utc_now_iso()
        routes_to_push: list[tuple[str, dict]] = []

        analysis = result.get('message_analysis') if isinstance(result.get('message_analysis'), dict) else {}
        intents = result.get('message_intents') or []
        q_list = [q for q in (result.get('quote_results') or []) if isinstance(q, dict)]
        dl_list = [d for d in (result.get('deal_results') or []) if isinstance(d, dict)]
        t_inqs = analysis.get('target_inquiry_ids') or []
        t_fzs = analysis.get('target_fuzzy_inquiry_ids') or []

        # 路由 3：批量报价接口
        if message.get('message_direction') != 'sent' and q_list and (is_market_quote_intent(intents, t_inqs, dl_list)
                       or len(q_list) >= 2 or message.get('message_direction') == 'received'):
            did = self._make_delivery_id('batch_quote', session_id, mid, session_epoch=session_epoch)
            routes_to_push.append((
                'batch_quote',
                {
                    'protocol': 'huaxia.downstream.batch_quote.v1',
                    'delivery_id': did,
                    'route': 'batch_quote',
                    'route_cn': '批量报价接口',
                    'domain': domain,
                    'session_id': session_id,
                    'message_id': mid,
                    'pushed_at': now_s,
                    'quote_count': len(ui_view['batch_quotes']),
                    'parent_fuzzy_inquiry_id': ui_view.get('parent_fuzzy_inquiry_id') or None,
                    'quotes': ui_view['batch_quotes'],
                },
            ))

        # 路由 1：询价接口（支持单消息命中多笔目标询价时逐笔独立推送，单笔保持 100% 原 delivery_id 与报文契约）
        inquiry_intents = {'NEW_INQUIRY', 'FUZZY_INQUIRY', 'COUNTER_QUOTE', 'MODIFY', 'SUPPLEMENT', 'MATCH_CONFIRM', 'CANCEL'}
        if (t_inqs or t_fzs) and (set(intents) & inquiry_intents):
            if 'DEAL_REPORT' not in intents:
                cur_inqs = [x for x in (result.get('current_results') or []) if isinstance(x, dict)]
                final_inqs = [x for x in (result.get('final_results') or []) if isinstance(x, dict)]
                all_inqs = {x.get('inquiry_id'): x for x in [*cur_inqs, *final_inqs] if x.get('inquiry_id')}
                matched_inqs = [all_inqs[tid] for tid in dict.fromkeys(t_inqs) if tid in all_inqs]
                if len(matched_inqs) > 1:
                    all_amends = ui_view.get('amendments') or []
                    for idx, inq_obj in enumerate(matched_inqs):
                        inq_sum = _format_spot_inquiry_summary(inq_obj)
                        iid = inq_sum['inquiry_id']
                        did = self._make_delivery_id(
                            'inquiry',
                            session_id,
                            mid,
                            session_epoch=session_epoch,
                            item_key=str(iid or idx),
                        )
                        inq_amends = [
                            am for am in all_amends
                            if isinstance(am, dict) and (not am.get('inquiry_id') or am.get('inquiry_id') == iid)
                        ]
                        routes_to_push.append((
                            'inquiry',
                            {
                                'protocol': 'huaxia.downstream.inquiry.v1',
                                'delivery_id': did,
                                'route': 'inquiry',
                                'route_cn': '实时询价接口',
                                'domain': domain,
                                'session_id': session_id,
                                'message_id': mid,
                                'pushed_at': now_s,
                                'inquiry_id': iid,
                                'parent_fuzzy_inquiry_id': inq_sum['parent_fuzzy_inquiry_id'] or None,
                                'inquiry_status': inq_sum['inquiry_status'],
                                'intent_codes': ui_view['intent_codes'],
                                'intent_cn': ui_view['intent_cn'],
                                'bond_code': inq_sum['bond_code'],
                                'market': inq_sum['market'],
                                'bond_name': inq_sum['bond_name'],
                                'our_direction': inq_sum['our_direction'],
                                'our_direction_cn': inq_sum['our_direction_cn'],
                                'bid_yield_pct': inq_sum['bid_yield_pct'],
                                'bid_volume_wan': inq_sum['bid_volume_wan'],
                                'ofr_yield_pct': inq_sum['ofr_yield_pct'],
                                'ofr_volume_wan': inq_sum['ofr_volume_wan'],
                                'highlighted_target_side': inq_sum['highlighted_target_side'],
                                'highlighted_target_yield_pct': inq_sum['highlighted_target_yield_pct'],
                                'highlighted_note_cn': inq_sum['highlighted_note_cn'],
                                'our_account_raw': inq_sum['our_account_raw'],
                                'settlement_raw': inq_sum['settlement_raw'],
                                'exercise_flag': inq_sum['exercise_flag'],
                                'delivery_date': inq_sum['delivery_date'],
                                'delivery_date_cn': inq_sum['delivery_date_cn'],
                                'delivery_date_full_cn': inq_sum['delivery_date_full_cn'],
                                'shorthands': ui_view['shorthands'],
                                'amendments': inq_amends,
                            },
                        ))
                else:
                    did = self._make_delivery_id('inquiry', session_id, mid, session_epoch=session_epoch)
                    routes_to_push.append((
                        'inquiry',
                        {
                            'protocol': 'huaxia.downstream.inquiry.v1',
                            'delivery_id': did,
                            'route': 'inquiry',
                            'route_cn': '实时询价接口',
                            'domain': domain,
                            'session_id': session_id,
                            'message_id': mid,
                            'pushed_at': now_s,
                            'inquiry_id': ui_view['inquiry_id'],
                            'parent_fuzzy_inquiry_id': ui_view.get('parent_fuzzy_inquiry_id') or None,
                            'inquiry_status': ui_view['inquiry_status'],
                            'intent_codes': ui_view['intent_codes'],
                            'intent_cn': ui_view['intent_cn'],
                            'bond_code': ui_view['bond_code'],
                            'market': ui_view['market'],
                            'bond_name': ui_view['bond_name'],
                            'our_direction': ui_view['our_direction'],
                            'our_direction_cn': ui_view['our_direction_cn'],
                            'bid_yield_pct': ui_view['bid_yield_pct'],
                            'bid_volume_wan': ui_view['bid_volume_wan'],
                            'ofr_yield_pct': ui_view['ofr_yield_pct'],
                            'ofr_volume_wan': ui_view['ofr_volume_wan'],
                            'highlighted_target_side': ui_view['highlighted_target_side'],
                            'highlighted_target_yield_pct': ui_view['highlighted_target_yield_pct'],
                            'highlighted_note_cn': ui_view['highlighted_note_cn'],
                            'our_account_raw': ui_view['our_account_raw'],
                            'settlement_raw': ui_view['settlement_raw'],
                            'exercise_flag': ui_view.get('exercise_flag', ''),
                            'delivery_date': ui_view.get('delivery_date', ''),
                            'delivery_date_cn': ui_view.get('delivery_date_cn', ''),
                            'delivery_date_full_cn': ui_view.get('delivery_date_full_cn', ''),
                            'shorthands': ui_view['shorthands'],
                            'amendments': ui_view['amendments'],
                        },
                    ))

        # 路由 2：成交接口（支持单消息含多笔成交单时逐笔独立推送，单笔保持 100% 原 delivery_id 与报文契约）
        if dl_list and ui_view.get('deal_info'):
            # 成交接口与逐笔卡片同源。缺项不能由最后一笔或焦点询价补齐。
            deal_infos = ui_view.get('deal_list') or [_format_spot_deal_info(d, message) for d in dl_list]

            for idx, d_info in enumerate(deal_infos):
                item_k = str(d_info['deal_id'] or idx) if len(deal_infos) > 1 else None
                did = self._make_delivery_id('deal', session_id, mid, session_epoch=session_epoch, item_key=item_k)
                routes_to_push.append((
                    'deal',
                    {
                        'protocol': 'huaxia.downstream.deal.v1',
                        'delivery_id': did,
                        'route': 'deal',
                        'route_cn': '成交要素接口',
                        'domain': domain,
                        'session_id': session_id,
                        'message_id': mid,
                        'pushed_at': now_s,
                        'deal_id': d_info['deal_id'],
                        'inquiry_id': d_info['inquiry_id'],
                        'confirmation_stage': d_info['confirmation_stage'],
                        'confirmation_stage_cn': d_info['confirmation_stage_cn'],
                        'bond_code': d_info['bond_code'],
                        'market': d_info['market'],
                        'bond_name': d_info['bond_name'],
                        'yield_pct': d_info['yield_pct'],
                        'net_price': d_info['net_price'],
                        'volume_wan': d_info['volume_wan'],
                        'deal_five_elements': {
                            'remaining_tenor': d_info['remaining_tenor'],
                            'exercise_flag': d_info['exercise_flag'],
                            'is_exercise': d_info['is_exercise'],
                            'our_direction': d_info['our_direction'],
                            'our_direction_cn': d_info['our_direction_cn'],
                            'counterparty': d_info['counterparty'],
                            'clearing_time': d_info['clearing_time'],
                            'delivery_date': d_info.get('delivery_date', ''),
                            'delivery_date_cn': d_info.get('delivery_date_cn', ''),
                            'delivery_date_full_cn': d_info.get('delivery_date_full_cn', ''),
                        },
                        'all_deals_in_message': dl_list,
                    },
                ))

        return routes_to_push

    def _execute_http_delivery(
        self,
        route: str,
        target_url: str,
        payload: dict,
        *,
        prior_attempts: int = 0,
        inline_retries: int = 2,
    ) -> tuple[str, int | None, dict | None, str | None, int, float, int]:
        """执行 HTTP POST 投递，返回 (status, http_code, ack_body, err_msg, total_attempts, elapsed_ms, next_retry_at_ms)。"""
        t0 = time.perf_counter()
        body_bytes = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode('utf-8')
        http_code: int | None = None
        ack_body: dict | None = None
        err_msg: str | None = None
        status = 'failed'
        transient = False
        attempts_used = int(prior_attempts)

        for local_try in range(1, max(1, int(inline_retries)) + 1):
            attempts_used += 1
            hdrs = {
                'Authorization': f'Bearer {self.api_key}',
                'Content-Type': 'application/json; charset=utf-8',
                'Idempotency-Key': payload['delivery_id'],
                'X-Huaxia-Route': route,
            }
            if self.signing_secret:
                ts_hdr, sig_hdr = sign_webhook_payload(self.signing_secret, body_bytes)
                hdrs['X-Huaxia-Timestamp'] = ts_hdr
                hdrs['X-Huaxia-Signature'] = sig_hdr
            req = facade_attr('urllib', urllib).request.Request(target_url, data=body_bytes, headers=hdrs, method='POST')
            try:
                with self._opener().open(req, timeout=self.timeout) as resp:
                    http_code = resp.status
                    raw_resp = resp.read(1024 * 1024)
                    ack_body = json.loads(raw_resp.decode('utf-8')) if raw_resp else {'accepted': True}
                    status = 'delivered'
                    err_msg = None
                    transient = False
                    break
            except urllib.error.HTTPError as he:
                http_code = he.code
                err_msg = f'HTTP_{he.code}'
                transient = he.code >= 500 or he.code in (408, 429)
                status = 'failed'
                if not transient or local_try >= inline_retries:
                    break
                time.sleep(0.15)
            except Exception as exc:
                err_msg = f'{type(exc).__name__}:{exc}'
                transient = True
                status = 'failed'
                if local_try >= inline_retries:
                    break
                time.sleep(0.15)

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        next_retry_ms = 0
        if status != 'delivered' and self.db_store is not None:
            if transient and attempts_used < self.max_attempts:
                status = 'retry_pending'
                backoff_ms = min(300_000, self.retry_base_ms * (2 ** max(0, attempts_used - 1)))
                next_retry_ms = epoch_ms_now() + backoff_ms
            else:
                status = 'dead_letter'
        return status, http_code, ack_body, err_msg, attempts_used, elapsed_ms, next_retry_ms

    def push_for_message(
        self,
        domain: str,
        session_id: str,
        message: dict,
        result: dict,
        ui_view: dict,
        *,
        session_epoch: str | None = None,
        turn_no: int = 0,
        route_payloads: list[tuple[str, dict]] | None = None,
        persisted: bool = False,
    ) -> list[dict]:
        deliveries = []
        items = (
            route_payloads
            if route_payloads is not None
            else self.build_route_payloads(domain, session_id, message, result, ui_view, session_epoch=session_epoch)
        )
        queued_retry = False
        for route, payload in items:
            if persisted and self.db_store is not None:
                claimed = self.db_store.claim_due_outbox_delivery(
                    delivery_id=payload['delivery_id'], lease_ms=2 * self.timeout * 1000 + 10_000,
                )
                if claimed is None:
                    current = self.db_store.get_outbox_delivery(payload['delivery_id'])
                    if current is not None:
                        current.pop('raw_target_url', None)
                        deliveries.append(current)
                    continue
                delivered = self.deliver_outbox_item(claimed, inline_retries=2)
                deliveries.append(delivered)
                queued_retry |= delivered['status'] == 'retry_pending'
                continue
            target_url = self._resolve_route_url(route)
            if target_url:
                status, http_code, ack_body, err_msg, attempts_used, elapsed_ms, next_retry_ms = self._execute_http_delivery(
                    route,
                    target_url,
                    payload,
                    prior_attempts=0,
                    inline_retries=2,
                )
            else:
                status = 'recorded_dry_run'
                http_code = None
                ack_body = None
                err_msg = None
                attempts_used = 0
                elapsed_ms = 0.0
                next_retry_ms = 0

            rec = {
                'delivery_id': payload['delivery_id'],
                'route': route,
                'route_cn': payload.get('route_cn', route),
                'domain': domain,
                'session_id': session_id,
                'session_epoch': session_epoch or '',
                'turn_no': turn_no,
                'message_id': message['message_id'],
                'raw_target_url': target_url or '',
                'target_url': target_url or '(未配置外部URL，已生成标准报文记入数据库 Outbox 审计队列)',
                'status': status,
                'http_status': http_code,
                'attempts': attempts_used,
                'max_attempts': self.max_attempts,
                'error': err_msg,
                'elapsed_ms': elapsed_ms,
                'pushed_at': payload['pushed_at'],
                'payload': payload,
                'ack': ack_body,
            }
            if self.db_store is not None:
                self.db_store.save_outbox_record(rec, next_retry_at_ms=next_retry_ms, max_attempts=self.max_attempts)
            if status == 'retry_pending':
                queued_retry = True
            public_rec = {k: v for k, v in rec.items() if k != 'raw_target_url'}
            deliveries.append(public_rec)
            with self._audit_lock:
                self._audit_log.appendleft(public_rec)
                self._stats[f'{route}:{status}'] += 1
                self._stats['total'] += 1
            log_fn = self.logger.warning if status in ('failed', 'retry_pending', 'dead_letter') else self.logger.info
            log_fn(
                '[DELIVER] route=%s status=%s session=%s message_id=%s delivery_id=%s http=%s attempts=%d elapsed_ms=%.2f url=%s err=%s',
                route,
                status,
                session_id,
                message['message_id'],
                payload['delivery_id'][:16],
                http_code,
                attempts_used,
                elapsed_ms,
                target_url or 'dry-run',
                err_msg or '-',
            )
        if queued_retry and callable(self.on_retry_queued):
            self.on_retry_queued()
        return deliveries

    def deliver_outbox_item(self, item: dict, *, inline_retries: int = 1) -> dict:
        """供后台 Outbox 退避重试线程或手工重推接口对单条 Outbox 记录执行投递（保持 payload 零篡改）。"""
        route = item['route']
        target_url = item.get('raw_target_url') or self._resolve_route_url(route) or ''
        payload = item['payload']
        now_pushed = utc_now_iso()
        prior_attempts = int(item.get('attempts') or 0)
        if not target_url:
            rec = {
                **item,
                'raw_target_url': '',
                'target_url': '(未配置外部URL，仍处于 dry-run 待绑定状态)',
                'status': 'recorded_dry_run',
                'pushed_at': now_pushed,
                'payload': payload,
            }
            if self.db_store is not None:
                self.db_store.save_outbox_record(rec, next_retry_at_ms=0, max_attempts=self.max_attempts)
            return {k: v for k, v in rec.items() if k not in ('raw_target_url', 'lease_id')}

        status, http_code, ack_body, err_msg, attempts_used, elapsed_ms, next_retry_ms = self._execute_http_delivery(
            route,
            target_url,
            payload,
            prior_attempts=prior_attempts,
            inline_retries=inline_retries,
        )
        rec = {
            **item,
            'raw_target_url': target_url,
            'target_url': target_url,
            'status': status,
            'http_status': http_code,
            'attempts': attempts_used,
            'max_attempts': self.max_attempts,
            'error': err_msg,
            'elapsed_ms': elapsed_ms,
            'pushed_at': now_pushed,
            'payload': payload,
            'ack': ack_body,
        }
        if self.db_store is not None:
            saved = self.db_store.save_outbox_record(rec, next_retry_at_ms=next_retry_ms, max_attempts=self.max_attempts)
            if not saved:
                current = self.db_store.get_outbox_delivery(item['delivery_id']) or item
                return {k: v for k, v in current.items() if k not in ('raw_target_url', 'lease_id')}
        public_rec = {k: v for k, v in rec.items() if k not in ('raw_target_url', 'lease_id')}
        with self._audit_lock:
            self._audit_log.appendleft(public_rec)
            self._stats[f'{route}:{status}'] += 1
            self._stats['total'] += 1
        return public_rec

    def retry_delivery_by_id(self, delivery_id: str) -> dict | None:
        """手工触发死信/失败/DryRun 投递单重推 (`POST /v1/deliveries/{delivery_id}/retry`)。已成功投递的记录严禁重推。"""
        if self.db_store is not None:
            existing = self.db_store.get_outbox_delivery(delivery_id)
            if existing is None:
                return None
            if existing.get('status') == 'delivered':
                raise StorageConflictError('DELIVERY_ALREADY_DELIVERED')
            eff_url = self._resolve_route_url(existing['route']) or existing.get('raw_target_url') or ''
            # 手工重推时若此前已耗尽死信上限，重置 attempts=0 重新给予完整尝试配额
            if int(existing.get('attempts') or 0) >= self.max_attempts:
                existing['attempts'] = 0
            marked = self.db_store.mark_outbox_for_manual_retry(
                delivery_id, override_url=eff_url, lease_ms=self.timeout * 1000 + 10_000,
            )
            if marked is None:
                return {k: v for k, v in existing.items() if k != 'raw_target_url'}
            marked['attempts'] = existing['attempts']
            return self.deliver_outbox_item(marked)

        with self._audit_lock:
            if any(x['delivery_id'] == delivery_id and x.get('status') == 'delivered' for x in self._audit_log):
                raise StorageConflictError('DELIVERY_ALREADY_DELIVERED')
            found = next((dict(x) for x in self._audit_log if x['delivery_id'] == delivery_id), None)
        if found is None:
            return None
        found['raw_target_url'] = self._resolve_route_url(found['route']) or ''
        return self.deliver_outbox_item(found)

    def list_deliveries(
        self,
        route: str | None = None,
        session_id: str | None = None,
        limit: int = 100,
        *,
        domain: str | None = None,
        status: str | None = None,
        offset: int = 0,
    ) -> list[dict]:
        if self.db_store is not None:
            return self.db_store.list_outbox_deliveries(
                route=route,
                session_id=session_id,
                domain=domain,
                status=status,
                limit=limit,
                offset=offset,
            )
        with self._audit_lock:
            items = list(self._audit_log)
        if route:
            items = [x for x in items if x['route'] == route]
        if session_id:
            items = [x for x in items if x['session_id'] == session_id]
        if domain:
            items = [x for x in items if x.get('domain') == domain]
        if status:
            items = [x for x in items if x.get('status') == status]
        off = max(0, int(offset))
        lim = max(1, min(int(limit), 500))
        return items[off : off + lim]

    def stats_snapshot(self) -> dict:
        if self.db_store is not None:
            return {'endpoints': self.all_endpoints(), 'counts': self.db_store.outbox_counts_snapshot()}
        with self._audit_lock:
            return {'endpoints': self.all_endpoints(), 'counts': dict(self._stats)}
