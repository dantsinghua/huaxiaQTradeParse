"""统一持久化仓储：会话上下文、逐轮消息、原图元数据与询价查询。"""
from __future__ import annotations

import base64
from collections import OrderedDict
import uuid

from .errors import (
    StorageConflictError,
    _json_dumps,
    _json_loads,
    apply_turn_review,
    compute_immutable_message_sha256,
    epoch_ms_now,
    make_image_key,
    make_message_key,
    make_scope_key,
    utc_now_iso,
)
from .inquiries import _extract_structured_inquiries


class SessionRepositoryMixin:
    """会话上下文、消息、原图与询价/修订查询 Mixin。"""

    # ------------------------------------------------------------------
    # 2. 会话上下文与逐轮解析结果事务持久化 (hx_sessions / hx_messages / hx_inquiries / hx_downstream_outbox)
    # ------------------------------------------------------------------
    def record_turn_and_outbox(
        self,
        *,
        domain: str,
        session_id: str,
        our_party: str,
        counterparty: str,
        session_epoch: str,
        total_turns: int,
        state: dict | None,
        history: list[dict],
        states_by_date: dict,
        histories_by_date: dict,
        created_at: str,
        updated_at: str,
        turn_no: int,
        execution_engine: str,
        message: dict,
        ui_view: dict,
        engine_result: dict,
        occurred_at_ms: int = 0,
        outbox_drafts: list[dict] | None = None,
        images: list[dict] | None = None,
        parser_trace: dict | None = None,
        review_flags: list[dict] | None = None,
        review_status: str = '',
        mq_drafts: list[dict] | None = None,
        queue_claim: dict | None = None,
        sync_claim: tuple[str, str] | None = None,
        check_head: bool = False,
        im_last_order: tuple[int, int] | list[int] | None = None,
    ) -> set[str]:
        """同一事务提交会话、业务数据、HTTP / MQ Outbox 和异步消费结果。"""
        scope = make_scope_key(domain, session_id)
        version = int((state or {}).get('version') or total_turns)
        mid = str(message.get('message_id') or '')
        mkey = make_message_key(domain, session_id, session_epoch, mid)
        imm_sha = compute_immutable_message_sha256(message, images=images)
        seq = message.get('source_sequence')
        seq_int = seq if isinstance(seq, int) and not isinstance(seq, bool) else turn_no
        complete_int = 1 if bool(message.get('source_text_complete', True)) else 0
        proc_status = str(engine_result.get('processing_status') or ui_view.get('processing_status') or 'ok')
        elapsed_ms = float(ui_view.get('elapsed_ms') or 0.0)

        # 在获取写事务锁之前完成所有重 JSON 序列化与参数预处理，最大限度缩短写锁持有时间
        state_json = _json_dumps(state) if state is not None else None
        history_json = _json_dumps(history)
        states_by_date_json = _json_dumps(dict(states_by_date))
        histories_by_date_json = _json_dumps(dict(histories_by_date))
        msg_for_db = {k: v for k, v in message.items() if k not in ('original_images', 'verified_files')}
        message_json = _json_dumps(msg_for_db)
        ui_view_json = _json_dumps(ui_view)
        engine_result_json = _json_dumps(engine_result)
        rr = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
        snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
        reply_mid = str(message.get('reply_to_message_id') or rr.get('message_id') or (snap or {}).get('message_id') or '').strip()[:191]
        snap_json = _json_dumps(snap) if snap else None
        trace_json = _json_dumps(parser_trace) if isinstance(parser_trace, dict) else None
        sync_flags = [f for f in (review_flags or []) if isinstance(f, dict)]
        flags_json = _json_dumps(sync_flags) if sync_flags else None
        rev_status = str(review_status or '')[:16]

        turn_im_order: tuple[int, int] | None = None
        if im_last_order is not None and len(im_last_order) == 2:
            turn_im_order = (int(im_last_order[0]), int(im_last_order[1]))
        elif isinstance(message.get('im'), dict):
            im_meta = message['im']
            t_ms = im_meta.get('time_ms')
            s_seq = im_meta.get('message_seq')
            turn_im_order = (
                int(t_ms if t_ms is not None else occurred_at_ms),
                int(s_seq if s_seq is not None else seq_int),
            )
        turn_im_order_json = _json_dumps([turn_im_order[0], turn_im_order[1]]) if turn_im_order is not None else None

        session_cols = [
            'domain', 'session_id', 'scope_key', 'our_party', 'counterparty',
            'session_epoch', 'version', 'total_turns', 'state_json', 'history_json',
            'states_by_date_json', 'histories_by_date_json', 'im_last_order_json',
            'created_at', 'updated_at',
        ]
        sess_sql = self._driver.upsert_sql(
            'hx_sessions', session_cols,
            ['domain', 'session_id'],
            [
                'our_party', 'counterparty', 'session_epoch', 'version', 'total_turns',
                'state_json', 'history_json', 'states_by_date_json', 'histories_by_date_json', 'updated_at',
            ],
            coalesce_cols=('im_last_order_json',),
        )
        sess_insert_ignore_sql = (
            self._driver.upsert_sql('hx_sessions', session_cols, ['domain', 'session_id'], [])
            if (check_head or queue_claim is not None) and turn_no == 1 and not session_epoch
            else None
        )
        msg_sql = self._driver.upsert_sql(
            'hx_messages',
            [
                'message_key', 'domain', 'session_id', 'session_epoch', 'turn_no',
                'message_id', 'conversation_id', 'conversation_type', 'source_account_id',
                'sender_id', 'message_direction', 'message_time', 'occurred_at_ms',
                'source_sequence', 'content_type', 'raw_text', 'immutable_sha256',
                'source_text_complete', 'processing_status', 'execution_engine',
                'elapsed_ms', 'message_json', 'ui_view_json', 'engine_result_json', 'created_at',
                'reply_to_message_id', 'reply_snapshot_json',
                'parser_trace_json', 'review_flags_json', 'review_status',
            ],
            ['message_key'],
            [
                'turn_no', 'processing_status', 'execution_engine', 'elapsed_ms',
                'ui_view_json', 'engine_result_json', 'parser_trace_json', 'review_status',
            ],
            coalesce_cols=('reply_to_message_id', 'reply_snapshot_json', 'review_flags_json'),
        )
        inq_rows, rev_rows = _extract_structured_inquiries(
            domain, session_id, session_epoch, turn_no, message, ui_view, engine_result
        )
        inq_sql = self._driver.upsert_sql(
            'hx_inquiries',
            [
                'domain', 'session_id', 'inquiry_id', 'session_epoch', 'inquiry_status',
                'direction', 'bond_code', 'market', 'bond_name', 'tenor',
                'rate_or_yield', 'volume_or_amount_wan', 'our_account',
                'counterparty_account', 'counterparty_institution', 'is_deal',
                'version', 'last_message_id', 'payload_json', 'created_at', 'updated_at',
            ],
            ['domain', 'session_id', 'inquiry_id', 'session_epoch'],
            [
                'inquiry_status', 'direction', 'bond_code', 'market', 'bond_name',
                'tenor', 'rate_or_yield', 'volume_or_amount_wan', 'our_account',
                'counterparty_account', 'counterparty_institution', 'is_deal',
                'version', 'last_message_id', 'payload_json', 'updated_at',
            ],
        )
        rev_sql = self._driver.upsert_sql(
            'hx_inquiry_revisions',
            [
                'revision_key', 'domain', 'session_id', 'inquiry_id', 'session_epoch',
                'version', 'turn_no', 'message_id', 'summary', 'operations_json', 'created_at',
            ],
            ['revision_key'],
            ['version', 'summary', 'operations_json'],
        )
        outbox_sql = self._driver.upsert_sql(
            'hx_downstream_outbox',
            [
                'delivery_id', 'route', 'route_cn', 'domain', 'session_id', 'session_epoch',
                'turn_no', 'message_id', 'target_url', 'payload_json', 'status',
                'attempts', 'max_attempts', 'next_retry_at_ms', 'pushed_at', 'created_at', 'updated_at',
            ],
            ['delivery_id'],
            [],
        )
        prepared_outbox: list[tuple] = []
        if outbox_drafts:
            now_ms = epoch_ms_now()
            for item in outbox_drafts:
                prepared_outbox.append((
                    item['delivery_id'],
                    item['route'],
                    item.get('route_cn') or item['route'],
                    domain,
                    session_id,
                    session_epoch,
                    turn_no,
                    mid,
                    item.get('target_url') or '',
                    _json_dumps(item['payload']),
                    item.get('status') or 'pending',
                    int(item.get('attempts') or 0),
                    int(item.get('max_attempts') or 8),
                    int(item.get('next_retry_at_ms') or now_ms),
                    item.get('pushed_at') or updated_at,
                    updated_at,
                    updated_at,
                ))
        prepared_mq = [
            (draft, self._mq_outbox_param_tuple(draft))
            for draft in (mq_drafts or ())
        ]
        prepared_flags = (
            self._prepare_review_flag_rows(
                message_key=mkey,
                domain=domain,
                session_id=session_id,
                session_epoch=session_epoch,
                message_id=mid,
                flags=sync_flags,
                review_run_id='',
                rule_version=str((parser_trace or {}).get('rule_version') or ''),
                now_s=updated_at,
            )
            if sync_flags
            else []
        )
        msg_params = (
            mkey,
            domain,
            session_id,
            session_epoch,
            turn_no,
            mid,
            str(message.get('conversation_id') or session_id),
            str(message.get('conversation_type') or 'single'),
            str(message.get('source_account_id') or our_party),
            str(message.get('sender_id') or ''),
            str(message.get('message_direction') or 'sent'),
            str(message.get('message_time') or updated_at),
            int(occurred_at_ms),
            int(seq_int),
            str(message.get('content_type') or 'text'),
            str(message.get('raw_text') or ''),
            imm_sha,
            complete_int,
            proc_status,
            execution_engine,
            elapsed_ms,
            message_json,
            ui_view_json,
            engine_result_json,
            updated_at,
            reply_mid,
            snap_json,
            trace_json,
            flags_json,
            rev_status,
        )

        inserted_mq = set()
        with self._driver.transaction(write=True) as cur:
            if sync_claim is not None:
                self.finish_sync_message(sync_claim, cursor=cur)
            if queue_claim is not None:
                if (queue_claim['domain'], queue_claim['session_id'], queue_claim['message_id']) != (domain, session_id, mid):
                    raise StorageConflictError('QUEUE_CLAIM_SCOPE_MISMATCH')
                if not self.finish_queued_qidian_message(queue_claim, cursor=cur):
                    raise StorageConflictError('QUEUE_LEASE_LOST')
            existing_im_raw: str | None = None
            existing_im_checked = False
            if check_head or queue_claim is not None:
                if sess_insert_ignore_sql is not None:
                    # 两台服务可同时创建首轮。先争用唯一键，避免对不存在的行加锁后同时写入。
                    cur.execute(
                        sess_insert_ignore_sql,
                        (domain, session_id, scope, our_party, counterparty, '', 0, 0, None,
                         '[]', '{}', '{}', None, created_at, updated_at),
                    )
                cur.execute(
                    'SELECT session_epoch, total_turns, im_last_order_json FROM hx_sessions WHERE domain=? AND session_id=?'
                    + self._driver.for_update_suffix(), (domain, session_id),
                )
                head = cur.fetchone() or {}
                if not head or (head.get('session_epoch') or '') != session_epoch:
                    raise StorageConflictError('SESSION_RESET_DURING_PARSE')
                if int(head.get('total_turns') or 0) != turn_no - 1:
                    raise StorageConflictError('QUEUE_SESSION_CHANGED' if queue_claim else 'SESSION_TURN_CHANGED')
                existing_im_raw = head.get('im_last_order_json')
                existing_im_checked = True
            eff_im_order_json = turn_im_order_json
            if turn_im_order is not None:
                if not existing_im_checked:
                    cur.execute(
                        'SELECT session_epoch, im_last_order_json FROM hx_sessions WHERE domain=? AND session_id=?',
                        (domain, session_id),
                    )
                    s_im = cur.fetchone()
                    if s_im and (s_im.get('session_epoch') or '') == session_epoch:
                        existing_im_raw = s_im.get('im_last_order_json')
                prev_ord = self._parse_im_order_json(existing_im_raw)
                if prev_ord is not None and prev_ord > turn_im_order:
                    eff_im_order_json = existing_im_raw
            cur.execute(
                sess_sql,
                (
                    domain,
                    session_id,
                    scope,
                    our_party,
                    counterparty,
                    session_epoch,
                    version,
                    total_turns,
                    state_json,
                    history_json,
                    states_by_date_json,
                    histories_by_date_json,
                    eff_im_order_json,
                    created_at,
                    updated_at,
                ),
            )
            cur.execute(msg_sql, msg_params)
            if prepared_flags:
                self._execute_prepared_review_flags(cur, prepared_flags)
            self._record_message_images(
                cur,
                domain=domain,
                session_id=session_id,
                session_epoch=session_epoch,
                message_id=mid,
                images=images or [],
                reply_message_id=reply_mid,
                now_s=updated_at,
            )
            for ir in inq_rows:
                cur.execute(
                    inq_sql,
                    (
                        ir['domain'], ir['session_id'], ir['inquiry_id'], ir['session_epoch'],
                        ir['inquiry_status'], ir['direction'], ir['bond_code'], ir['market'],
                        ir['bond_name'], ir['tenor'], ir['rate_or_yield'], ir['volume_or_amount_wan'],
                        ir['our_account'], ir['counterparty_account'], ir['counterparty_institution'],
                        ir['is_deal'], ir['version'], ir['last_message_id'], ir['payload_json'],
                        ir['now_s'], ir['now_s'],
                    ),
                )
            for rr_row in rev_rows:
                cur.execute(
                    rev_sql,
                    (
                        rr_row['revision_key'], rr_row['domain'], rr_row['session_id'], rr_row['inquiry_id'],
                        rr_row['session_epoch'], rr_row['version'], rr_row['turn_no'], rr_row['message_id'],
                        rr_row['summary'], rr_row['operations_json'], rr_row['created_at'],
                    ),
                )
            for ob_params in prepared_outbox:
                cur.execute(outbox_sql, ob_params)
            for draft, mq_pre in prepared_mq:
                if draft.get('route') == 'repo_raw_message':
                    # 采集先行入队与解析重放可能有不同轮次，原始消息按同私聊、同源编号只记一次。
                    cur.execute(
                        "SELECT 1 FROM hx_mq_outbox WHERE domain='money_market' AND route='repo_raw_message' "
                        "AND session_id=? AND message_id=? LIMIT 1",
                        (session_id, draft['message_id']),
                    )
                    if cur.fetchone() is not None:
                        continue
                if self.insert_mq_outbox_record_if_absent(draft, cursor=cur, _prepared=mq_pre):
                    inserted_mq.add(draft['mq_message_id'])
        return inserted_mq

    # ------------------------------------------------------------------
    # 2b. 图片元数据（hx_message_images）：body=本条消息原图，reply=被引消息原图指针。
    #     字节只在异步排队期间暂存（image_bytes），解析成功即清空；同步路径从不落字节。
    # ------------------------------------------------------------------
    def _image_upsert_sql(self) -> str:
        return self._driver.upsert_sql(
            'hx_message_images',
            [
                'image_key', 'domain', 'session_id', 'session_epoch', 'message_id', 'role', 'image_index',
                'source_message_id', 'sha256', 'size_bytes', 'media_type', 'status', 'storage',
                'created_at', 'updated_at',
            ],
            ['image_key'],
            ['session_epoch', 'sha256', 'size_bytes', 'media_type', 'status', 'updated_at'],
        )

    def _record_message_images(
        self,
        cur,
        *,
        domain: str,
        session_id: str,
        session_epoch: str,
        message_id: str,
        images: list[dict],
        reply_message_id: str,
        now_s: str,
    ) -> None:
        sql = self._image_upsert_sql()
        for im in images:
            idx = int(im.get('image_index') or 0)
            cur.execute(sql, (
                make_image_key(domain, session_id, message_id, 'body', idx), domain, session_id, session_epoch,
                message_id, 'body', idx, message_id, str(im.get('sha256') or ''), int(im.get('size_bytes') or 0),
                str(im.get('media_type') or ''), str(im.get('status') or ''), 'none', now_s, now_s,
            ))
        if reply_message_id and reply_message_id != message_id:
            cur.execute(
                "SELECT image_index, sha256, size_bytes, media_type, status FROM hx_message_images "
                "WHERE domain=? AND session_id=? AND message_id=? AND role='body' ORDER BY image_index ASC",
                (domain, session_id, reply_message_id),
            )
            for row in cur.fetchall():
                idx = int(row['image_index'] or 0)
                cur.execute(sql, (
                    make_image_key(domain, session_id, message_id, 'reply', idx), domain, session_id, session_epoch,
                    message_id, 'reply', idx, reply_message_id, str(row['sha256'] or ''), int(row['size_bytes'] or 0),
                    str(row['media_type'] or ''), str(row['status'] or ''), 'pointer', now_s, now_s,
                ))

    def list_message_images(self, domain: str, session_id: str, message_id: str) -> list[dict]:
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT message_id, role, image_index, source_message_id, sha256, size_bytes, media_type, status, storage, '
                'CASE WHEN image_bytes IS NULL THEN 0 ELSE 1 END AS has_bytes '
                'FROM hx_message_images WHERE domain=? AND session_id=? AND message_id=? ORDER BY role ASC, image_index ASC',
                (domain, session_id, message_id),
            )
            return [dict(r) for r in cur.fetchall()]

    @staticmethod
    def _body_image_metadata(cur, domain, session_id, epoch, mid):
        cur.execute("SELECT image_index,sha256,size_bytes,media_type,status FROM hx_message_images "
                    "WHERE domain=? AND session_id=? AND session_epoch=? AND message_id=? AND role='body' "
                    "ORDER BY image_index", (domain, session_id, epoch, mid))
        return [dict(row) for row in cur.fetchall()]

    def body_image_metadata(self, domain, session_id, epoch, mid):
        with self._driver.transaction(write=False) as cur:
            return self._body_image_metadata(cur, domain, session_id, epoch, mid)

    def load_message_record(self, domain: str, session_id: str, session_epoch: str, message_id: str) -> dict | None:
        """按 message_id 读取本会话（当前 epoch）某条已解析消息的原文与识别结果，供引用上下文使用。"""
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT message_id, message_direction, raw_text, engine_result_json FROM hx_messages '
                'WHERE domain=? AND session_id=? AND session_epoch=? AND message_id=? ORDER BY turn_no DESC LIMIT 1',
                (domain, session_id, session_epoch, message_id),
            )
            row = cur.fetchone()
        if row is None:
            return None
        return {
            'message_id': row['message_id'],
            'message_direction': row['message_direction'],
            'raw_text': row['raw_text'],
            'engine_result': _json_loads(row['engine_result_json'], {}),
        }

    def load_message_reply_columns(self, domain: str, session_id: str, message_id: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT reply_to_message_id, reply_snapshot_json FROM hx_messages '
                'WHERE domain=? AND session_id=? AND message_id=? ORDER BY turn_no DESC LIMIT 1',
                (domain, session_id, message_id),
            )
            row = cur.fetchone()
        if row is None:
            return None
        return {
            'reply_to_message_id': row['reply_to_message_id'] or '',
            'reply_snapshot': _json_loads(row['reply_snapshot_json'], None),
        }

    def _stash_queued_images(self, cur, entry: dict, now_s: str) -> dict | None:
        """异步排队：把原图字节暂存到 hx_message_images，返回不含 base64 的 dispatch 副本（只留图片引用）。"""
        disp = entry.get('dispatch_payload')
        if not isinstance(disp, dict):
            return disp
        imgs = disp.get('original_images')
        if not isinstance(imgs, list) or not imgs:
            return disp
        sql = self._driver.upsert_sql(
            'hx_message_images',
            [
                'image_key', 'domain', 'session_id', 'session_epoch', 'message_id', 'role', 'image_index',
                'source_message_id', 'sha256', 'size_bytes', 'media_type', 'status', 'storage', 'image_bytes',
                'created_at', 'updated_at',
            ],
            ['image_key'],
            ['sha256', 'size_bytes', 'media_type', 'status', 'storage', 'image_bytes', 'updated_at'],
        )
        slim_imgs: list[dict] = []
        for idx, im in enumerate(imgs):
            if not isinstance(im, dict):
                slim_imgs.append(im)
                continue
            slim = {k: v for k, v in im.items() if k != 'data_base64'}
            raw_b = None
            if im.get('status') == 'available' and isinstance(im.get('data_base64'), str):
                try:
                    raw_b = base64.b64decode(im['data_base64'], validate=True)
                except Exception:
                    raw_b = None
            if raw_b is not None:
                slim['image_ref'] = 'hx_message_images'
            size = im.get('size_bytes')
            cur.execute(sql, (
                make_image_key(entry['domain'], entry['session_id'], entry['message_id'], 'body', idx),
                entry['domain'], entry['session_id'], '', entry['message_id'], 'body', idx, entry['message_id'],
                str(im.get('sha256') or ''), size if isinstance(size, int) and not isinstance(size, bool) else 0,
                str(im.get('media_type') or ''), str(im.get('status') or ''), 'queued' if raw_b is not None else 'none',
                raw_b, now_s, now_s,
            ))
            slim_imgs.append(slim)
        return {**disp, 'original_images': slim_imgs}

    def _rehydrate_queued_images(self, cur, claim_row: dict, disp: dict) -> dict:
        imgs = disp.get('original_images') if isinstance(disp, dict) else None
        if not isinstance(imgs, list) or not any(isinstance(im, dict) and im.get('image_ref') for im in imgs):
            return disp
        out_imgs: list = []
        for idx, im in enumerate(imgs):
            if not (isinstance(im, dict) and im.get('image_ref')):
                out_imgs.append(im)
                continue
            cur.execute(
                'SELECT image_bytes FROM hx_message_images WHERE image_key=?',
                (make_image_key(claim_row['domain'], claim_row['session_id'], claim_row['message_id'], 'body', idx),),
            )
            row = cur.fetchone()
            raw_b = row.get('image_bytes') if row else None
            if isinstance(raw_b, memoryview):
                raw_b = raw_b.tobytes()
            full = {k: v for k, v in im.items() if k != 'image_ref'}
            if isinstance(raw_b, (bytes, bytearray)) and raw_b:
                full['data_base64'] = base64.b64encode(bytes(raw_b)).decode('ascii')
            else:
                full['status'] = 'missing_original'
                full['reason'] = 'QUEUED_IMAGE_BYTES_UNAVAILABLE'
            out_imgs.append(full)
        return {**disp, 'original_images': out_imgs}

    def session_head(self, domain: str, session_id: str) -> tuple[str, int]:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT session_epoch, total_turns FROM hx_sessions WHERE domain=? AND session_id=?',
                        (domain, session_id))
            row = cur.fetchone() or {}
            return row.get('session_epoch') or '', int(row.get('total_turns') or 0)

    @staticmethod
    def _parse_im_order_json(raw: str | None) -> tuple[int, int] | None:
        if not raw:
            return None
        val = _json_loads(raw, None)
        if isinstance(val, (list, tuple)) and len(val) == 2:
            try:
                return (int(val[0]), int(val[1]))
            except (TypeError, ValueError):
                return None
        return None

    @staticmethod
    def _has_open_inquiries(state_obj) -> bool:
        if not isinstance(state_obj, dict):
            return False
        for item in state_obj.get('inquiries') or ():
            if isinstance(item, dict) and item.get('status') not in ('cancelled', 'filled', 'expired'):
                return True
        return False

    def peek_session_sticky_meta(self, domain: str, session_id: str) -> dict | None:
        """轻量探测会话活跃度：仅查 hx_sessions 主键，不加载 turns / outbox / business_rows。"""
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT total_turns, state_json, states_by_date_json, updated_at '
                'FROM hx_sessions WHERE domain=? AND session_id=?',
                (domain, session_id),
            )
            row = cur.fetchone()
        if row is None or int(row.get('total_turns') or 0) <= 0:
            return None
        has_open = self._has_open_inquiries(_json_loads(row.get('state_json'), None))
        if not has_open:
            sbd = _json_loads(row.get('states_by_date_json'), {})
            if isinstance(sbd, dict):
                has_open = any(self._has_open_inquiries(v) for v in sbd.values())
        return {
            'has_open': has_open,
            'updated_at': str(row.get('updated_at') or ''),
            'total_turns': int(row.get('total_turns') or 0),
        }

    def peek_session_sticky_active(self, domain: str, session_id: str) -> bool | None:
        """快速判断会话是否已有未结案询价：不存在或 0 轮返回 None，有未结案询价返回 True，否则 False。"""
        meta = self.peek_session_sticky_meta(domain, session_id)
        return None if meta is None else bool(meta['has_open'])

    def _session_deliveries(self, cur, domain, session_id, epoch, first, limit, *, before=None):
        sql = ('SELECT * FROM hx_downstream_outbox WHERE domain=? AND session_id=? AND session_epoch=? '
               'AND turn_no>=? ')
        params = [domain, session_id, epoch, first]
        if before is not None:
            sql += 'AND turn_no<? '
            params.append(before)
        sql += 'ORDER BY turn_no DESC, created_at DESC'
        if self.dialect == 'sqlite':
            # 测试台同轮的多份草稿共享时间戳。倒取最近记录后还要反转，平局时也须按写入顺序倒取。
            sql += ', rowid DESC'
        cur.execute(sql + ' LIMIT ?', (*params, max(1, int(limit))))
        return list(reversed(cur.fetchall()))

    def load_session(
        self,
        domain: str,
        session_id: str,
        *,
        max_turns: int = 200,
        max_outbox: int = 500,
    ) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT * FROM hx_sessions WHERE domain=? AND session_id=?',
                (domain, session_id),
            )
            srow = cur.fetchone()
            if srow is None:
                return None
            epoch = srow['session_epoch'] or ''
            cur.execute(
                'SELECT * FROM hx_messages WHERE domain=? AND session_id=? AND session_epoch=? '
                'ORDER BY turn_no DESC LIMIT ?',
                (domain, session_id, epoch, max(1, int(max_turns))),
            )
            mrows = list(reversed(cur.fetchall()))
            if mrows:
                min_turn = int(mrows[0]['turn_no'] or 0)
                orows = self._session_deliveries(cur, domain, session_id, epoch, min_turn, max_outbox)
            else:
                orows = []

            # 优先直读 hx_sessions.im_last_order_json；旧库未落盘时仅做有界回扫，避免全表 LIKE 扫描。
            im_order = self._parse_im_order_json(srow.get('im_last_order_json'))
            fallback_scan_rows = None
            if im_order is None:
                total_turns = int(srow.get('total_turns') or 0)
                if total_turns > len(mrows):
                    cur.execute(
                        'SELECT occurred_at_ms, source_sequence, message_json FROM hx_messages '
                        'WHERE domain=? AND session_id=? AND session_epoch=? '
                        'ORDER BY turn_no DESC LIMIT 500',
                        (domain, session_id, epoch),
                    )
                    fallback_scan_rows = cur.fetchall()
        turns = self._restore_turns(domain, session_id, mrows, orows)
        session = self._restore_session(epoch, srow, turns)
        if im_order is None:
            scan_src = fallback_scan_rows if fallback_scan_rows is not None else mrows
            best: tuple[int, int] | None = None
            for mr in scan_src:
                raw_mj = mr.get('message_json') or ''
                if '"im":' not in raw_mj:
                    continue
                mj = _json_loads(raw_mj, {})
                if isinstance(mj, dict) and isinstance(mj.get('im'), dict):
                    cand = (int(mr.get('occurred_at_ms') or 0), int(mr.get('source_sequence') or 0))
                    if best is None or cand > best:
                        best = cand
            im_order = best
        if im_order is not None:
            session['im_last_order'] = im_order
        return session

    def load_earlier_turns(self, domain: str, session_id: str, epoch: str, before_turn: int) -> dict | None:
        """只读当前会话段中锚点之前的回执，不扩容解析器的热历史。"""
        size = 100
        with self._driver.transaction(write=False) as cur:
            # 首条必须仍为页面所持有的锚点。尾部多取一条判断是否还有上一页。
            cur.execute(
                'SELECT m.* FROM hx_messages m JOIN hx_sessions s ON s.domain=m.domain '
                'AND s.session_id=m.session_id AND s.session_epoch=m.session_epoch '
                'WHERE m.domain=? AND m.session_id=? AND m.session_epoch=? AND s.scope_key=? '
                'AND m.turn_no<=? ORDER BY m.turn_no DESC LIMIT ?',
                (domain, session_id, epoch, make_scope_key(domain, session_id), before_turn, size + 2),
            )
            found = cur.fetchall()
            if not found or found[0]['turn_no'] != before_turn:
                return None
            messages = list(reversed(found[1:size + 1]))
            deliveries = []
            if messages:
                deliveries = self._session_deliveries(
                    cur, domain, session_id, epoch, messages[0]['turn_no'], 500, before=before_turn,
                )
        return {
            'domain': domain, 'session_id': session_id, 'session_epoch': epoch,
            'turns': self._restore_turns(domain, session_id, messages, deliveries),
            'has_earlier': len(found) > size + 1,
        }

    def save_tester_reply(self, turn: dict, digest: str) -> None:
        """把提交后才产生的回执写入测试台消息的扩展信息，不触发第二次入库或投递。"""
        message = turn['message']
        key = make_message_key(turn['domain'], turn['session_id'], turn['session_epoch'], message['message_id'])
        extra = {k: turn[k] for k in (
            'target_parser', 'route_decision', 'business_rows', 'parser', 'risk_flags',
            'mq_deliveries', 'mq_event_id', 'workflow_id', 'workflow_run_id', 'workflow_attempts', 'used_llm',
        ) if k in turn}
        saved = {k: v for k, v in message.items() if k not in ('original_images', 'verified_files')}
        saved.update(_tester_request_sha256=digest, _tester_reply=extra)
        saved_json = _json_dumps(saved)
        with self._driver.transaction(write=True) as cur:
            cur.execute('UPDATE hx_messages SET message_json=? WHERE message_key=?', (saved_json, key))

    def load_tester_turn(self, domain: str, session_id: str, message_id: str) -> tuple[str, dict] | None:
        """只回读当前会话代次下的指定消息，不受历史列表截断或接收端重启影响。"""
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT m.* FROM hx_messages m JOIN hx_sessions s ON s.domain=m.domain '
                'AND s.session_id=m.session_id AND s.session_epoch=m.session_epoch '
                'WHERE m.domain=? AND m.session_id=? AND m.message_id=? AND s.scope_key=?',
                (domain, session_id, message_id, make_scope_key(domain, session_id)),
            )
            row = cur.fetchone()
            if row is None or row['message_id'] != message_id:
                return None
            epoch = row['session_epoch'] or ''
            cur.execute(
                'SELECT * FROM hx_downstream_outbox WHERE domain=? AND session_id=? AND session_epoch=? '
                'AND message_id=? ORDER BY created_at ASC' + (', rowid ASC' if self.dialect == 'sqlite' else ''),
                (domain, session_id, epoch, message_id),
            )
            deliveries = cur.fetchall()
        digest = _json_loads(row['message_json'], {}).get('_tester_request_sha256', '')
        turn = self._restore_turns(domain, session_id, [row], deliveries)[0]
        turn['session_epoch'] = epoch
        return digest, turn

    def _restore_turns(self, domain: str, session_id: str, mrows, orows) -> list[dict]:
        dlv_by_msg_turn: dict[tuple[int, str], list[dict]] = {}
        for orow in orows:
            key = (int(orow['turn_no'] or 0), str(orow['message_id']))
            dlv_by_msg_turn.setdefault(key, []).append(self._format_outbox_row(orow))

        turns: list[dict] = []
        for mr in mrows:
            t_no = int(mr['turn_no'])
            mid = str(mr['message_id'])
            exec_eng = mr['execution_engine'] or ''
            msg_obj = _json_loads(mr['message_json'], {})
            tester_digest = msg_obj.pop('_tester_request_sha256', None)
            tester_reply = msg_obj.pop('_tester_reply', None)
            eng_obj = _json_loads(mr['engine_result_json'], {})
            p_trace = _json_loads(mr.get('parser_trace_json'), None) if mr.get('parser_trace_json') else None
            r_flags = _json_loads(mr.get('review_flags_json'), []) if mr.get('review_flags_json') else []
            rev_st = mr.get('review_status') or ''

            combined_flags: list[dict] = []
            seen_fsigs: set[tuple[str, str, str, str]] = set()
            for fl in [*(r_flags if isinstance(r_flags, list) else []), *((p_trace or {}).get('risk_flags') or [])]:
                if not isinstance(fl, dict):
                    continue
                sig = (
                    str(fl.get('source') or ''),
                    str(fl.get('code') or ''),
                    str(fl.get('field') or ''),
                    str(fl.get('target_ref') or ''),
                )
                if sig not in seen_fsigs:
                    seen_fsigs.add(sig)
                    combined_flags.append(fl)

            if isinstance(p_trace, dict) and 'fast_path' in p_trace:
                fast_flag = bool(p_trace['fast_path'])
            else:
                fast_flag = not str(exec_eng).startswith('dify-http:')

            # 快照中的空列表同样是有效的当时结果。仅旧库缺少快照的历史才走兼容投影。
            recorded = (tester_reply or {}).get('business_rows', eng_obj.get('business_rows'))
            if isinstance(recorded, list):
                b_rows = recorded
            elif domain == 'spot_bond':
                from huaxia.bond_parser.business_view import build_bond_business_rows
                b_rows = build_bond_business_rows(
                    eng_obj,
                    message=msg_obj,
                    parser_trace=p_trace or {'fast_path': fast_flag},
                    review_flags=combined_flags,
                )
            else:
                from huaxia.repo_parser.business_view import build_repo_business_rows
                b_rows = build_repo_business_rows(
                    eng_obj,
                    message=msg_obj,
                    parser_trace=p_trace or {'fast_path': fast_flag},
                    review_flags=combined_flags,
                )

            turn_item = {
                'turn_no': t_no,
                'domain': domain,
                'session_id': session_id,
                'session_epoch': mr.get('session_epoch') or '',
                'execution_engine': exec_eng,
                'workflow_id': (p_trace or {}).get('workflow_id') or '',
                'workflow_run_id': (p_trace or {}).get('workflow_run_id') or (
                    exec_eng.split(':', 1)[1] if exec_eng.startswith('dify-http:') else ''
                ),
                'workflow_attempts': (p_trace or {}).get('workflow_attempts') or [],
                'used_llm': not fast_flag if 'fast_path' in (p_trace or {}) else None,
                'message': msg_obj,
                'ui_view': _json_loads(mr['ui_view_json'], {}),
                'downstream_deliveries': dlv_by_msg_turn.get((t_no, mid), []),
                'engine_result': eng_obj,
                'parser': {
                    'service': 'bond_parser' if domain == 'spot_bond' else 'repo_parser',
                    'driver': str((p_trace or {}).get('driver') or exec_eng.split(':', 1)[0]),
                    'fast_path': fast_flag,
                    'fast_path_label': '纯规则直出' if fast_flag else '大模型辅助',
                    'risk_flags': combined_flags,
                    'review_status': rev_st,
                },
                'business_rows': b_rows,
                'risk_flags': combined_flags,
            }
            if tester_reply:
                turn_item.update(tester_reply)
            elif tester_digest:
                turn_item['delivery_unconfirmed'] = True
            if mr.get('review_flags_json'):
                turn_item['review_flags'] = r_flags
            if rev_st:
                turn_item['review_status'] = rev_st
                if combined_flags and (not tester_reply or combined_flags != tester_reply.get('risk_flags')):
                    apply_turn_review(turn_item, combined_flags, rev_st)
            turns.append(turn_item)
        return turns

    @staticmethod
    def _restore_session(epoch, srow, turns) -> dict:
        raw_sbd = _json_loads(srow['states_by_date_json'], {})
        raw_hbd = _json_loads(srow['histories_by_date_json'], {})
        sbd = OrderedDict(raw_sbd.items()) if isinstance(raw_sbd, dict) else OrderedDict()
        hbd = OrderedDict((k, list(v)) for k, v in raw_hbd.items()) if isinstance(raw_hbd, dict) else OrderedDict()
        state = _json_loads(srow['state_json'], None)
        history = _json_loads(srow['history_json'], [])
        if srow['domain'] == 'money_market' and not sbd and isinstance(state, dict) and state.get('business_date'):
            day = state['business_date']
            sbd[day] = state
            hbd.setdefault(day, history)

        return {
            'domain': srow['domain'],
            'session_id': srow['session_id'],
            'our_party': srow['our_party'],
            'counterparty': srow['counterparty'],
            'session_epoch': epoch,
            'state': state,
            'history': history,
            'states_by_date': sbd,
            'histories_by_date': hbd,
            'turns': turns,
            'total_turns': int(srow['total_turns'] or len(turns)),
            'created_at': srow['created_at'],
            'updated_at': srow['updated_at'],
        }

    def list_sessions(self, *, domain: str | None = None, limit: int = 200, offset: int = 0) -> list[dict]:
        lim = max(1, min(int(limit), 1000))
        off = max(0, int(offset))
        with self._driver.transaction(write=False) as cur:
            if domain:
                cur.execute(
                    'SELECT domain, session_id, our_party, counterparty, session_epoch, total_turns, created_at, updated_at '
                    'FROM hx_sessions WHERE domain=? ORDER BY updated_at DESC LIMIT ? OFFSET ?',
                    (domain, lim, off),
                )
            else:
                cur.execute(
                    'SELECT domain, session_id, our_party, counterparty, session_epoch, total_turns, created_at, updated_at '
                    'FROM hx_sessions ORDER BY updated_at DESC LIMIT ? OFFSET ?',
                    (lim, off),
                )
            rows = cur.fetchall()
        return [
            {
                'domain': r['domain'],
                'session_id': r['session_id'],
                'our_party': r['our_party'],
                'counterparty': r['counterparty'],
                'turn_count': int(r['total_turns'] or 0),
                'session_epoch': r['session_epoch'] or '',
                'created_at': r['created_at'],
                'updated_at': r['updated_at'],
            }
            for r in rows
        ]

    def reset_session(self, domain: str, session_id: str, new_epoch: str, *, purge: bool = False) -> bool:
        now_s = utc_now_iso()
        with self._driver.transaction(write=True) as cur:
            # 和消费提交保持相同锁序。已在旧会话上开始的解析不得在重置后作为新首轮重放。
            # 保留原始收件和失败证据，不触碰其他会话和未领取的新消息。
            cur.execute(
                "SELECT message_id, source_id, batch_id, lease_id, attempts FROM hx_qidian_messages "
                "WHERE domain=? AND session_id=? AND status='queued' AND attempts>0"
                + self._driver.for_update_suffix(), (domain, session_id),
            )
            for row in cur.fetchall():
                claim = dict(row)
                if not claim['lease_id']:
                    # 已退避的旧一轮暂时没有持有人，在同一事务内认领并结束。
                    claim['lease_id'] = uuid.uuid4().hex
                    cur.execute("UPDATE hx_qidian_messages SET lease_id=? WHERE message_id=? "
                                "AND status='queued' AND lease_id IS NULL", (claim['lease_id'], claim['message_id']))
                self.finish_queued_qidian_message(claim, error='SESSION_RESET_DURING_PARSE',
                                                  max_attempts=1, cursor=cur)
            cur.execute(
                'SELECT session_id FROM hx_sessions WHERE domain=? AND session_id=?',
                (domain, session_id),
            )
            exists = cur.fetchone() is not None
            if not exists:
                return False
            if purge:
                cur.execute('DELETE FROM hx_messages WHERE domain=? AND session_id=?', (domain, session_id))
                cur.execute('DELETE FROM hx_inquiries WHERE domain=? AND session_id=?', (domain, session_id))
                cur.execute('DELETE FROM hx_inquiry_revisions WHERE domain=? AND session_id=?', (domain, session_id))
                cur.execute('DELETE FROM hx_message_images WHERE domain=? AND session_id=?', (domain, session_id))
                cur.execute('DELETE FROM hx_sessions WHERE domain=? AND session_id=?', (domain, session_id))
                return True
            cur.execute(
                'UPDATE hx_sessions SET session_epoch=?, version=0, total_turns=0, state_json=NULL, '
                'history_json=?, states_by_date_json=?, histories_by_date_json=?, im_last_order_json=NULL, updated_at=? '
                'WHERE domain=? AND session_id=?',
                (new_epoch, '[]', '{}', '{}', now_s, domain, session_id),
            )
            return True

    # ------------------------------------------------------------------
    # 3. 结构化业务数据查询 (GET /v1/messages, GET /v1/inquiries, GET /v1/inquiries/.../revisions)
    # ------------------------------------------------------------------
    def query_messages(
        self,
        *,
        domain: str | None = None,
        session_id: str | None = None,
        status: str | None = None,
        keyword: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        clauses: list[str] = []
        args: list = []
        if domain:
            clauses.append('domain=?')
            args.append(domain)
        if session_id:
            clauses.append('session_id=?')
            args.append(session_id)
        if status:
            clauses.append('processing_status=?')
            args.append(status)
        if keyword:
            clauses.append('raw_text LIKE ?')
            args.append(f'%{keyword}%')
        where_sql = (' WHERE ' + ' AND '.join(clauses)) if clauses else ''
        lim = max(1, min(int(limit), 500))
        off = max(0, int(offset))

        with self._driver.transaction(write=False) as cur:
            cur.execute(f'SELECT COUNT(*) AS cnt FROM hx_messages{where_sql}', tuple(args))
            total = int((cur.fetchone() or {}).get('cnt') or 0)
            cur.execute(
                f'SELECT domain, session_id, session_epoch, turn_no, message_id, message_direction, '
                f'sender_id, message_time, content_type, raw_text, processing_status, execution_engine, '
                f'elapsed_ms, ui_view_json, created_at FROM hx_messages{where_sql} '
                f'ORDER BY created_at DESC, turn_no DESC LIMIT ? OFFSET ?',
                tuple([*args, lim, off]),
            )
            rows = cur.fetchall()
        items = [
            {
                'domain': r['domain'],
                'session_id': r['session_id'],
                'session_epoch': r['session_epoch'],
                'turn_no': int(r['turn_no']),
                'message_id': r['message_id'],
                'message_direction': r['message_direction'],
                'sender_id': r['sender_id'],
                'message_time': r['message_time'],
                'content_type': r['content_type'],
                'raw_text': r['raw_text'],
                'processing_status': r['processing_status'],
                'execution_engine': r['execution_engine'],
                'elapsed_ms': float(r['elapsed_ms'] or 0),
                'ui_view': _json_loads(r['ui_view_json'], {}),
                'created_at': r['created_at'],
            }
            for r in rows
        ]
        return {'total': total, 'limit': lim, 'offset': off, 'items': items}

    def query_inquiries(
        self,
        *,
        domain: str | None = None,
        session_id: str | None = None,
        status: str | None = None,
        bond_code: str | None = None,
        is_deal: bool | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        clauses: list[str] = []
        args: list = []
        if domain:
            clauses.append('i.domain=?')
            args.append(domain)
        if session_id:
            clauses.append('i.session_id=?')
            args.append(session_id)
        if status:
            clauses.append('i.inquiry_status=?')
            args.append(status)
        if bond_code:
            clauses.append('i.bond_code LIKE ?')
            args.append(f'%{bond_code}%')
        if is_deal is not None:
            clauses.append('i.is_deal=?')
            args.append(1 if is_deal else 0)
        # 默认仅关联会话当前活跃 epoch 的询价单
        join_sql = ' FROM hx_inquiries i INNER JOIN hx_sessions s ON i.domain=s.domain AND i.session_id=s.session_id AND i.session_epoch=s.session_epoch'
        where_sql = (' WHERE ' + ' AND '.join(clauses)) if clauses else ''
        lim = max(1, min(int(limit), 500))
        off = max(0, int(offset))

        with self._driver.transaction(write=False) as cur:
            cur.execute(f'SELECT COUNT(*) AS cnt{join_sql}{where_sql}', tuple(args))
            total = int((cur.fetchone() or {}).get('cnt') or 0)
            cur.execute(
                f'SELECT i.*{join_sql}{where_sql} ORDER BY i.updated_at DESC LIMIT ? OFFSET ?',
                tuple([*args, lim, off]),
            )
            rows = cur.fetchall()
        items = [
            {
                'domain': r['domain'],
                'session_id': r['session_id'],
                'inquiry_id': r['inquiry_id'],
                'inquiry_status': r['inquiry_status'],
                'direction': r['direction'],
                'bond_code': r['bond_code'],
                'market': r['market'],
                'bond_name': r['bond_name'],
                'tenor': r['tenor'],
                'rate_or_yield': r['rate_or_yield'],
                'volume_or_amount_wan': r['volume_or_amount_wan'],
                'our_account': r['our_account'],
                'counterparty_account': r['counterparty_account'],
                'counterparty_institution': r['counterparty_institution'],
                'is_deal': bool(r['is_deal']),
                'version': int(r['version'] or 1),
                'last_message_id': r['last_message_id'],
                'payload': _json_loads(r['payload_json'], {}),
                'created_at': r['created_at'],
                'updated_at': r['updated_at'],
            }
            for r in rows
        ]
        return {'total': total, 'limit': lim, 'offset': off, 'items': items}

    def get_inquiry_revisions(self, domain: str, session_id: str, inquiry_id: str) -> list[dict]:
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT session_epoch FROM hx_sessions WHERE domain=? AND session_id=?',
                (domain, session_id),
            )
            srow = cur.fetchone()
            epoch = (srow or {}).get('session_epoch') or ''
            cur.execute(
                'SELECT * FROM hx_inquiry_revisions WHERE domain=? AND session_id=? AND inquiry_id=? AND session_epoch=? '
                'ORDER BY turn_no ASC, version ASC',
                (domain, session_id, inquiry_id, epoch),
            )
            rows = cur.fetchall()
        return [
            {
                'domain': r['domain'],
                'session_id': r['session_id'],
                'inquiry_id': r['inquiry_id'],
                'version': int(r['version']),
                'turn_no': int(r['turn_no']),
                'message_id': r['message_id'],
                'summary': r['summary'],
                'operations': _json_loads(r['operations_json'], []),
                'created_at': r['created_at'],
            }
            for r in rows
        ]

