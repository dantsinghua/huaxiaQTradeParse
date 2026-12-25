"""统一持久化仓储：企点/QTrade 批次幂等账本、复核标记、IM 文件栅栏与异步入队消费。"""
from __future__ import annotations

from collections import OrderedDict
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import hashlib
import uuid

from .errors import (
    BatchIdConflictError,
    MessageIdConflictError,
    StorageConflictError,
    _immutable_evidence,
    _json_dumps,
    _json_loads,
    epoch_ms_now,
    make_message_key,
    utc_now_iso,
)


class IngressRepositoryMixin:
    """上游采集接入、幂等账本、复核标记、文件栅栏与异步队列 Mixin。"""

    # ------------------------------------------------------------------
    # 4. 上游企点/QTrade 批次幂等账本、异步入队消费与采集席位管理
    # ------------------------------------------------------------------
    def _upgrade_legacy_message_digest(self, cur, source_id, entry, old_digest):
        """旧收件摘要未包含媒体。仅在原队列或原解析记录能够还原全部附加依据时升级。"""
        if old_digest not in entry.get('legacy_message_digests', ()):
            return False
        mid = entry['message_id']
        domain, session_id = entry['domain'], entry['session_id']
        cur.execute('SELECT dispatch_json FROM hx_qidian_messages WHERE message_id=? AND source_id=? '
                    'AND domain=? AND session_id=? AND immutable_sha256=?',
                    (mid, source_id, domain, session_id, old_digest))
        inbox = cur.fetchone()
        if not inbox:
            return False
        prior = _json_loads(inbox['dispatch_json'], None)
        images = None
        if prior is None:
            cur.execute('SELECT session_epoch,message_json FROM hx_messages WHERE domain=? AND session_id=? '
                        'AND message_id=? LIMIT 2', (domain, session_id, mid))
            rows = cur.fetchall()
            if len(rows) != 1:
                return False
            prior = _json_loads(rows[0]['message_json'], None)
            images = self._body_image_metadata(cur, domain, session_id, rows[0]['session_epoch'], mid)
        proposed = entry.get('dispatch_payload')
        if (not isinstance(prior, dict) or not isinstance(proposed, dict)
                or _immutable_evidence(prior, images) != _immutable_evidence(proposed)):
            return False
        cur.execute('UPDATE hx_qidian_messages SET immutable_sha256=? WHERE message_id=? AND immutable_sha256=?',
                    (entry['immutable_sha256'], mid, old_digest))
        return cur.rowcount == 1

    def precheck_or_enqueue_qidian_batch(
        self,
        *,
        source_id: str,
        batch_id: str,
        payload_sha256: str,
        status_meta: dict,
        observed_iso: str,
        msg_entries: list[dict],
        ingest_mode: str = 'sync',
    ) -> dict:
        """原子检查批次/消息防篡改幂等性；若为 `async` 模式则直接在事务内通过无更新列占位 + FOR UPDATE 落库排队并立即返回。"""
        now_s = utc_now_iso()
        now_ms = epoch_ms_now()
        lock_sfx = self._driver.for_update_suffix()

        with self._driver.transaction(write=True) as cur:
            batch_claim_tag = ''
            is_new_batch = False
            if ingest_mode == 'async':
                # P0-B2: MySQL READ COMMITTED 下先无更新列 INSERT IGNORE 占位再 SELECT FOR UPDATE，消除查空后并发覆写竞态
                batch_claim_tag = f'batch-init:{uuid.uuid4().hex}'
                b_ins_sql = self._driver.upsert_sql(
                    'hx_qidian_batches',
                    ['source_id', 'batch_id', 'payload_sha256', 'ingest_mode', 'message_count', 'status', 'last_error', 'received_at', 'updated_at'],
                    ['source_id', 'batch_id'],
                    [],
                )
                cur.execute(
                    b_ins_sql,
                    (
                        source_id,
                        batch_id,
                        payload_sha256,
                        'async',
                        len(msg_entries),
                        'batch_init',
                        batch_claim_tag,
                        now_s,
                        now_s,
                    ),
                )
                cur.execute(
                    f'SELECT payload_sha256, status, last_error FROM hx_qidian_batches WHERE source_id=? AND batch_id=?{lock_sfx}',
                    (source_id, batch_id),
                )
                b_existing = cur.fetchone()
                if b_existing is None:
                    raise StorageConflictError('INGRESS_RECHECK')
                is_new_batch = (b_existing['status'] == 'batch_init' and b_existing.get('last_error') == batch_claim_tag)
                if not is_new_batch:
                    if b_existing['payload_sha256'] != payload_sha256:
                        raise BatchIdConflictError('BATCH_ID_CONFLICT')
                    if b_existing['status'] in ('processed', 'queued'):
                        return {'duplicate_batch': True, 'to_dispatch': [], 'new_entries': []}
                    if b_existing['status'] == 'batch_init':
                        raise StorageConflictError('INGRESS_RECHECK')
            else:
                cur.execute(
                    f'SELECT payload_sha256, status FROM hx_qidian_batches WHERE source_id=? AND batch_id=?{lock_sfx}',
                    (source_id, batch_id),
                )
                b_existing = cur.fetchone()
                if b_existing is not None:
                    if b_existing['payload_sha256'] != payload_sha256:
                        raise BatchIdConflictError('BATCH_ID_CONFLICT')
                    if b_existing['status'] in ('processed', 'queued'):
                        return {'duplicate_batch': True, 'to_dispatch': [], 'new_entries': []}

            # 整批预检/占位 message_id 防篡改冲突（任何一条篡改则整批抛 409 回滚，绝不部分写入或覆写已 processed 行）
            existing_mids: set[str] = set()
            seen_batch_shas: dict[str, str] = {}
            new_entries: list[dict] = []
            to_dispatch: list[dict] = []
            claimed_new_mids: dict[str, str] = {}

            m_ins_sql = self._driver.upsert_sql(
                'hx_qidian_messages',
                [
                    'message_id', 'source_id', 'batch_id', 'domain', 'session_id',
                    'immutable_sha256', 'occurred_at_ms', 'source_sequence', 'dispatch_json',
                    'status', 'attempts', 'available_at_ms', 'lease_id', 'created_at', 'updated_at',
                ],
                ['message_id'],
                [],
            )

            for entry in msg_entries:
                mid = entry['message_id']
                msha = entry['immutable_sha256']
                if mid in seen_batch_shas:
                    if seen_batch_shas[mid] != msha:
                        raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                    continue
                seen_batch_shas[mid] = msha

                if ingest_mode == 'async':
                    msg_claim = f'qd-init:{uuid.uuid4().hex}'
                    cur.execute(
                        m_ins_sql,
                        (
                            mid,
                            source_id,
                            batch_id,
                            entry['domain'],
                            entry['session_id'],
                            msha,
                            int(entry.get('occurred_at_ms') or 0),
                            int(entry.get('source_sequence') or 0),
                            None,
                            'qd_init',
                            0,
                            now_ms,
                            msg_claim,
                            now_s,
                            now_s,
                        ),
                    )
                    cur.execute(
                        f'SELECT immutable_sha256, status, lease_id FROM hx_qidian_messages WHERE message_id=?{lock_sfx}',
                        (mid,),
                    )
                    m_row = cur.fetchone()
                    if m_row is None:
                        raise StorageConflictError('INGRESS_RECHECK')
                    if m_row['status'] == 'qd_init' and m_row.get('lease_id') == msg_claim:
                        claimed_new_mids[mid] = msg_claim
                        new_entries.append(entry)
                        if entry.get('dispatch_payload') is not None:
                            to_dispatch.append(entry['dispatch_payload'])
                    else:
                        if (m_row['immutable_sha256'] != msha and not self._upgrade_legacy_message_digest(
                                cur, source_id, entry, m_row['immutable_sha256'])):
                            raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                        if m_row['status'] in ('processed', 'queued', 'qd_init', 'im_init', 'sync_pending'):
                            existing_mids.add(mid)
                        else:
                            new_entries.append(entry)
                            if entry.get('dispatch_payload') is not None:
                                to_dispatch.append(entry['dispatch_payload'])
                else:
                    cur.execute(
                        f'SELECT immutable_sha256, status FROM hx_qidian_messages WHERE message_id=?{lock_sfx}',
                        (mid,),
                    )
                    m_row = cur.fetchone()
                    if m_row is not None:
                        if (m_row['immutable_sha256'] != msha and not self._upgrade_legacy_message_digest(
                                cur, source_id, entry, m_row['immutable_sha256'])):
                            raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                        if m_row['status'] in ('processed', 'queued'):
                            existing_mids.add(mid)
                            continue
                    new_entries.append(entry)
                    if entry.get('dispatch_payload') is not None:
                        to_dispatch.append(entry['dispatch_payload'])

            if ingest_mode == 'async':
                last_received = None
                for entry in new_entries:
                    mid = entry['message_id']
                    disp = self._stash_queued_images(cur, entry, now_s)
                    # 同批同秒且未给来源序时保留原始入队顺序。毫秒级批次时间会让编号反向排序。
                    received = datetime.now(timezone.utc)
                    if last_received and received <= last_received:
                        received = last_received + timedelta(microseconds=1)
                    last_received = received
                    final_m_status = 'queued' if disp is not None else 'processed'
                    disp_str = _json_dumps(disp) if disp is not None else None
                    created_str = received.strftime('%Y-%m-%dT%H:%M:%S.%fZ')
                    if mid in claimed_new_mids:
                        cur.execute(
                            'UPDATE hx_qidian_messages SET dispatch_json=?, status=?, available_at_ms=?, '
                            'lease_id=NULL, created_at=?, updated_at=? WHERE message_id=? AND status=? AND lease_id=?',
                            (disp_str, final_m_status, now_ms, created_str, now_s, mid, 'qd_init', claimed_new_mids[mid]),
                        )
                    else:
                        cur.execute(
                            "UPDATE hx_qidian_messages SET dispatch_json=?, status=?, available_at_ms=?, "
                            "lease_id=NULL, updated_at=? WHERE message_id=? "
                            "AND status NOT IN ('processed', 'queued', 'sync_pending')",
                            (disp_str, final_m_status, now_ms, now_s, mid),
                        )
                final_b_status = 'queued' if to_dispatch else 'processed'
                if is_new_batch:
                    cur.execute(
                        'UPDATE hx_qidian_batches SET status=?, last_error=NULL, updated_at=? '
                        'WHERE source_id=? AND batch_id=? AND status=? AND last_error=?',
                        (final_b_status, now_s, source_id, batch_id, 'batch_init', batch_claim_tag),
                    )
                else:
                    cur.execute(
                        "UPDATE hx_qidian_batches SET status=?, last_error=NULL, updated_at=? "
                        "WHERE source_id=? AND batch_id=? AND status NOT IN ('processed', 'queued')",
                        (final_b_status, now_s, source_id, batch_id),
                    )
                self._upsert_collector_heartbeat(cur, source_id, status_meta, observed_iso, now_s)

            return {
                'duplicate_batch': False,
                'to_dispatch': to_dispatch,
                'new_entries': new_entries,
            }

    def finalize_sync_qidian_batch(
        self,
        *,
        source_id: str,
        batch_id: str,
        payload_sha256: str,
        message_count: int,
        status_meta: dict,
        observed_iso: str,
        new_entries: list[dict],
    ) -> None:
        now_s = utc_now_iso()
        lock_sfx = self._driver.for_update_suffix()
        b_ins_sql = self._driver.upsert_sql(
            'hx_qidian_batches',
            ['source_id', 'batch_id', 'payload_sha256', 'ingest_mode', 'message_count', 'status', 'last_error', 'received_at', 'updated_at'],
            ['source_id', 'batch_id'],
            [],
        )
        m_ins_sql = self._driver.upsert_sql(
            'hx_qidian_messages',
            [
                'message_id', 'source_id', 'batch_id', 'domain', 'session_id',
                'immutable_sha256', 'occurred_at_ms', 'source_sequence', 'dispatch_json',
                'status', 'attempts', 'available_at_ms', 'created_at', 'updated_at',
            ],
            ['message_id'],
            [],
        )
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                b_ins_sql,
                (source_id, batch_id, payload_sha256, 'sync', int(message_count), 'processed', None, now_s, now_s),
            )
            cur.execute(
                f'SELECT payload_sha256, status FROM hx_qidian_batches WHERE source_id=? AND batch_id=?{lock_sfx}',
                (source_id, batch_id),
            )
            b_row = cur.fetchone()
            if b_row is not None:
                if b_row['payload_sha256'] != payload_sha256:
                    raise BatchIdConflictError('BATCH_ID_CONFLICT')
                if b_row['status'] != 'processed':
                    cur.execute(
                        "UPDATE hx_qidian_batches SET status='processed', last_error=NULL, updated_at=? "
                        "WHERE source_id=? AND batch_id=? AND status!='processed'",
                        (now_s, source_id, batch_id),
                    )
            for entry in new_entries:
                mid = entry['message_id']
                msha = entry['immutable_sha256']
                cur.execute(
                    m_ins_sql,
                    (
                        mid,
                        source_id,
                        batch_id,
                        entry['domain'],
                        entry['session_id'],
                        msha,
                        int(entry.get('occurred_at_ms') or 0),
                        int(entry.get('source_sequence') or 0),
                        None,
                        'processed',
                        1,
                        0,
                        now_s,
                        now_s,
                    ),
                )
                cur.execute(
                    f'SELECT immutable_sha256, status FROM hx_qidian_messages WHERE message_id=?{lock_sfx}',
                    (mid,),
                )
                m_row = cur.fetchone()
                if m_row is not None:
                    if m_row['immutable_sha256'] != msha:
                        raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                    if m_row['status'] != 'processed':
                        cur.execute(
                            "UPDATE hx_qidian_messages SET status='processed', updated_at=? "
                            "WHERE message_id=? AND status!='processed'",
                            (now_s, mid),
                        )
            self._upsert_collector_heartbeat(cur, source_id, status_meta, observed_iso, now_s)

    def _upsert_collector_heartbeat(self, cur, source_id: str, status_meta: dict, observed_iso: str, now_s: str) -> None:
        lock_sfx = self._driver.for_update_suffix()
        cur.execute(f'SELECT observed_at, default_domain FROM hx_collector_sources WHERE source_id=?{lock_sfx}', (source_id,))
        prev = cur.fetchone()
        if prev and prev.get('observed_at'):
            try:
                prev_dt = datetime.fromisoformat(str(prev['observed_at']).replace('Z', '+00:00'))
                curr_dt = datetime.fromisoformat(str(observed_iso).replace('Z', '+00:00'))
                if curr_dt < prev_dt:
                    return
            except Exception:
                pass
        default_dom = (prev or {}).get('default_domain')
        c_sql = self._driver.upsert_sql(
            'hx_collector_sources',
            [
                'source_id', 'default_domain', 'account_id', 'client_running',
                'logged_in', 'online', 'capture_status', 'observed_at', 'status_json', 'updated_at',
            ],
            ['source_id'],
            [
                'account_id', 'client_running', 'logged_in', 'online',
                'capture_status', 'observed_at', 'status_json', 'updated_at',
            ],
        )
        cur.execute(
            c_sql,
            (
                source_id,
                default_dom,
                status_meta.get('account_id'),
                None if status_meta.get('client_running') is None else (1 if status_meta.get('client_running') else 0),
                None if status_meta.get('logged_in') is None else (1 if status_meta.get('logged_in') else 0),
                None if status_meta.get('online') is None else (1 if status_meta.get('online') else 0),
                status_meta.get('capture_status'),
                observed_iso,
                _json_dumps(status_meta),
                now_s,
            ),
        )

    @staticmethod
    def _prepare_review_flag_rows(
        *,
        message_key: str,
        domain: str,
        session_id: str,
        session_epoch: str,
        message_id: str,
        flags: list[dict],
        review_run_id: str,
        rule_version: str,
        now_s: str,
    ) -> list[tuple]:
        prepared: list[tuple] = []
        for fl in flags:
            if not isinstance(fl, dict):
                continue
            src = str(fl.get('source') or 'F-D')[:16]
            code = str(fl.get('code') or 'UNKNOWN')[:64]
            fld = str(fl.get('field') or '')[:64]
            tref = str(fl.get('target_ref') or '')[:128]
            fkey = hashlib.sha256(f'{message_key}|{src}|{code}|{fld}|{tref}'.encode('utf-8')).hexdigest()
            prepared.append((
                fkey,
                message_key,
                domain,
                session_id,
                session_epoch,
                message_id,
                src,
                code,
                fld,
                tref,
                _json_dumps(fl['rule_value']) if 'rule_value' in fl and fl['rule_value'] is not None else None,
                _json_dumps(fl['suspected_value']) if 'suspected_value' in fl and fl['suspected_value'] is not None else None,
                str(fl.get('reason') or '')[:1024],
                str(review_run_id or fl.get('review_run_id') or '')[:128],
                str(rule_version or fl.get('rule_version') or '')[:64],
                str(fl.get('status') or 'open')[:16],
                str(fl.get('handled_by') or '')[:128],
                now_s,
                now_s,
            ))
        return prepared

    def _execute_prepared_review_flags(self, cur, prepared_rows: list[tuple]) -> None:
        flag_sql = self._driver.upsert_sql(
            'hx_review_flags',
            [
                'flag_key', 'message_key', 'domain', 'session_id', 'session_epoch', 'message_id',
                'source', 'code', 'field', 'target_ref', 'rule_value_json', 'suspected_value_json',
                'reason', 'review_run_id', 'rule_version', 'status', 'handled_by', 'created_at', 'updated_at',
            ],
            ['flag_key'],
            [
                'rule_value_json', 'suspected_value_json', 'reason',
                'review_run_id', 'rule_version', 'updated_at',
            ],
        )
        for params in prepared_rows:
            cur.execute(flag_sql, params)

    def _upsert_review_flag_rows(
        self,
        cur,
        *,
        message_key: str,
        domain: str,
        session_id: str,
        session_epoch: str,
        message_id: str,
        flags: list[dict],
        review_run_id: str,
        rule_version: str,
        now_s: str,
    ) -> None:
        prepared = self._prepare_review_flag_rows(
            message_key=message_key,
            domain=domain,
            session_id=session_id,
            session_epoch=session_epoch,
            message_id=message_id,
            flags=flags,
            review_run_id=review_run_id,
            rule_version=rule_version,
            now_s=now_s,
        )
        if prepared:
            self._execute_prepared_review_flags(cur, prepared)

    def update_review_flags(
        self,
        *,
        domain: str,
        session_id: str,
        session_epoch: str,
        message_id: str,
        flags: list[dict],
        status: str,
        review_run_id: str = '',
        rule_version: str = '',
    ) -> bool:
        mkey = make_message_key(domain, session_id, session_epoch, message_id)
        now_s = utc_now_iso()
        lock_sfx = self._driver.for_update_suffix()
        with self._driver.transaction(write=True) as cur:
            cur.execute(f'SELECT review_flags_json FROM hx_messages WHERE message_key=?{lock_sfx}', (mkey,))
            row = cur.fetchone()
            if row is None:
                return False
            existing = _json_loads(row.get('review_flags_json'), [])
            merged_by_sig: OrderedDict[tuple[str, str, str, str], dict] = OrderedDict()
            for item in [*(existing if isinstance(existing, list) else []), *(flags or [])]:
                if not isinstance(item, dict):
                    continue
                sig = (
                    str(item.get('source') or 'F-D'),
                    str(item.get('code') or ''),
                    str(item.get('field') or ''),
                    str(item.get('target_ref') or ''),
                )
                merged_by_sig[sig] = item
            merged_list = list(merged_by_sig.values())
            cur.execute(
                'UPDATE hx_messages SET review_flags_json=?, review_status=? WHERE message_key=?',
                (_json_dumps(merged_list) if merged_list else None, str(status or 'done')[:16], mkey),
            )
            if flags:
                self._upsert_review_flag_rows(
                    cur,
                    message_key=mkey,
                    domain=domain,
                    session_id=session_id,
                    session_epoch=session_epoch,
                    message_id=message_id,
                    flags=[f for f in flags if isinstance(f, dict)],
                    review_run_id=review_run_id,
                    rule_version=rule_version,
                    now_s=now_s,
                )
        return True

    def list_review_flags(
        self,
        *,
        domain: str | None = None,
        status: str | None = 'open',
        limit: int = 200,
        offset: int = 0,
    ) -> list[dict]:
        clauses: list[str] = []
        args: list = []
        if domain:
            clauses.append('domain=?')
            args.append(domain)
        if status:
            clauses.append('status=?')
            args.append(status)
        where_sql = (' WHERE ' + ' AND '.join(clauses)) if clauses else ''
        lim = max(1, min(int(limit), 500))
        off = max(0, int(offset))
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                f'SELECT * FROM hx_review_flags{where_sql} ORDER BY created_at DESC LIMIT ? OFFSET ?',
                tuple([*args, lim, off]),
            )
            return [dict(r) for r in cur.fetchall()]

    def set_review_flag_status(self, flag_key: str, status: str, actor: str = '') -> bool:
        now_s = utc_now_iso()
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                'UPDATE hx_review_flags SET status=?, handled_by=?, updated_at=? WHERE flag_key=?',
                (str(status)[:16], str(actor)[:128], now_s, flag_key),
            )
            return bool(cur.rowcount)

    def find_ingress_receipt(self, key, session_id, message_id, *, native_key=None):
        """先读收件登记，再核对旧同步版本已写入的消息或原始流水，防止升级后再次解析。"""
        with self._driver.transaction(write=False) as cur:
            for ident in dict.fromkeys((key, native_key or key)):
                cur.execute('SELECT message_id, source_id, batch_id, immutable_sha256, domain, session_id, status, '
                            'occurred_at_ms, source_sequence, required_files_json, '
                            "CASE WHEN status='sync_pending' THEN dispatch_json ELSE NULL END AS sync_json "
                            'FROM hx_qidian_messages WHERE message_id=?', (ident,))
                row = cur.fetchone()
                if row is not None:
                    receipt = dict(row)
                    pending_files = _json_loads(receipt.pop('required_files_json'), None)
                    if isinstance(pending_files, dict):
                        receipt['repair'] = pending_files.get('repair')
                    elif isinstance(pending_files, list):
                        receipt['required_file_ids'] = pending_files
                    options = _json_loads(receipt.pop('sync_json'), {})
                    receipt['parse'] = options.get('parse', True)
                    return receipt
            cur.execute('SELECT domain, message_json FROM hx_messages WHERE message_id=? AND session_id=? '
                        'ORDER BY created_at ASC LIMIT 1', (message_id, session_id))
            prior = cur.fetchone()
            if prior:
                return {'domain': prior['domain'], 'session_id': session_id,
                        'legacy_turn': _json_loads(prior['message_json'], {})}
            # ix_hx_mq_outbox_session 的首列是业务域，不能只用会话号去查所有业务。
            cur.execute("SELECT payload_json FROM hx_mq_outbox WHERE domain='money_market' AND route='repo_raw_message' "
                        "AND session_id=? AND message_id=? ORDER BY created_at ASC LIMIT 1", (session_id, message_id))
            raw = cur.fetchone()
            if raw:
                return {'domain': 'money_market', 'session_id': session_id,
                        'legacy_raw': _json_loads(raw['payload_json'], {}).get('data') or {}}
        return None

    def _check_ingress_alias(self, cur, key, other_key):
        """旧版自定义会话号与有序协议的原生键可能不同，必须在登记的同一写事务内核对。"""
        if not other_key or key == other_key:
            return
        cur.execute('SELECT status FROM hx_qidian_messages WHERE message_id=?'
                    + self._driver.for_update_suffix(), (other_key,))
        if cur.fetchone() is not None:
            raise StorageConflictError('INGRESS_RECHECK')

    def claim_sync_message(self, key, digest, domain, session_id, source_id, *, time_ms=0, native_key=None,
                           parse=True):
        """没有序号的兼容请求也要先登记身份。sync_pending 不交给异步队列消费。"""
        now, stamp, lease = epoch_ms_now(), utc_now_iso(), uuid.uuid4().hex
        columns = ['message_id', 'source_id', 'batch_id', 'domain', 'session_id', 'immutable_sha256',
                   'status', 'created_at', 'updated_at', 'occurred_at_ms', 'dispatch_json']
        with self._driver.transaction(write=True) as cur:
            cur.execute(self._driver.upsert_sql('hx_qidian_messages', columns, ['message_id'], []),
                        (key, source_id, 'legacy-sync', domain, session_id, digest, 'sync_pending', stamp, stamp, time_ms,
                         _json_dumps({'parse': bool(parse)})))
            self._check_ingress_alias(cur, key, native_key)
            cur.execute('SELECT batch_id, domain, immutable_sha256, status, lease_id, available_at_ms FROM hx_qidian_messages '
                        'WHERE message_id=?' + self._driver.for_update_suffix(), (key,))
            row = cur.fetchone()
            if row['batch_id'] != 'legacy-sync' or row['domain'] != domain:
                raise StorageConflictError('INGRESS_RECHECK')
            if row['immutable_sha256'] != digest:
                raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
            if row['status'] == 'processed':
                return None
            if row['status'] != 'sync_pending' or (row['lease_id'] and row['available_at_ms'] > now):
                raise StorageConflictError('SYNC_MESSAGE_BUSY')
            # 正常结束立即释放，进程中断后允许同一报文重新认领。旧持有人不能提交。
            cur.execute("UPDATE hx_qidian_messages SET lease_id=?, available_at_ms=?, updated_at=? "
                        "WHERE message_id=?", (lease, now + 600_000, stamp, key))
        return key, lease

    def finish_sync_message(self, claim, *, cursor=None, failed=False):
        if cursor is None:
            with self._driver.transaction(write=True) as cur:
                return self.finish_sync_message(claim, cursor=cur, failed=failed)
        cursor.execute("UPDATE hx_qidian_messages SET status=?, lease_id=NULL, available_at_ms=0, updated_at=?, "
                       "dispatch_json=CASE WHEN ?=1 THEN dispatch_json ELSE NULL END "
                       "WHERE message_id=? AND status='sync_pending' AND lease_id=?",
                       ('sync_pending' if failed else 'processed', utc_now_iso(), int(failed), *claim))
        if not failed and cursor.rowcount != 1:
            raise StorageConflictError('SYNC_MESSAGE_LEASE_LOST')

    def enqueue_im_message(
        self,
        *,
        source_id: str,
        message_id: str,
        domain: str,
        session_id: str,
        immutable_sha256: str,
        occurred_at_ms: int,
        source_sequence: int,
        dispatch_payload: dict,
        available_at_ms: int,
        sync_key: str | None = None,
        barrier_digest: str | None = None,
    ) -> str:
        """外部 IM 采集端单条消息入有序队列（复用 hx_qidian_messages）。

        返回 'queued' 或 'duplicate'；同 message_id 内容不同抛 MessageIdConflictError。
        若该 message_id 此前因附件校验失败处于 'awaiting_file' 队头屏障态，允许上游补传文件后
        重发该消息并原地升级为 'queued'（即使修正文件后附件 file_id sha256 发生变化也放行）。
        available_at_ms 是重排窗口到期时间：窗口内晚到的更早消息仍会被先消费。
        """
        now_s = utc_now_iso()
        lock_sfx = self._driver.for_update_suffix()
        claim_id = f'im-init:{uuid.uuid4().hex}'
        batch_hash = hashlib.sha256(message_id.encode('utf-8')).hexdigest()[:32]
        disp_json = _json_dumps(dispatch_payload)
        m_ins_sql = self._driver.upsert_sql(
            'hx_qidian_messages',
            [
                'message_id', 'source_id', 'batch_id', 'domain', 'session_id',
                'immutable_sha256', 'occurred_at_ms', 'source_sequence', 'dispatch_json',
                'status', 'attempts', 'available_at_ms', 'lease_id', 'required_files_json', 'created_at', 'updated_at',
            ],
            ['message_id'],
            [],
        )
        with self._driver.transaction(write=True) as cur:
            # P0-B2: 先无更新列占位，再 FOR UPDATE 锁行校验，杜绝 READ COMMITTED 并发覆写已存在/processed 行
            cur.execute(
                m_ins_sql,
                (
                    message_id,
                    source_id,
                    batch_hash,
                    domain,
                    session_id,
                    immutable_sha256,
                    int(occurred_at_ms),
                    int(source_sequence),
                    disp_json,
                    'im_init',
                    0,
                    int(available_at_ms),
                    claim_id,
                    None,
                    now_s,
                    now_s,
                ),
            )
            cur.execute(
                f'SELECT batch_id, immutable_sha256, status, lease_id FROM hx_qidian_messages WHERE message_id=?{lock_sfx}',
                (message_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise StorageConflictError('INGRESS_RECHECK')
            if row['status'] == 'im_init' and row.get('lease_id') == claim_id:
                self._check_ingress_alias(cur, message_id, sync_key)
                cur.execute(
                    "UPDATE hx_qidian_messages SET status='queued', lease_id=NULL WHERE message_id=? AND status='im_init' AND lease_id=?",
                    (message_id, claim_id),
                )
                return 'queued'
            if row['batch_id'] == 'legacy-sync' or row['status'] in ('im_init', 'im_barrier_init', 'qd_init'):
                raise StorageConflictError('INGRESS_RECHECK')
            if row['status'] == 'awaiting_file':
                if sync_key and row['immutable_sha256'] != barrier_digest:
                    raise StorageConflictError('INGRESS_RECHECK')
                self._check_ingress_alias(cur, message_id, sync_key)
                cur.execute(
                    "UPDATE hx_qidian_messages SET source_id=?, domain=?, session_id=?, immutable_sha256=?, "
                    "occurred_at_ms=?, source_sequence=?, dispatch_json=?, status='queued', attempts=0, quota_attempts=0, "
                    "available_at_ms=?, lease_id=NULL, last_error=NULL, required_files_json=NULL, updated_at=? "
                    "WHERE message_id=? AND status='awaiting_file'",
                    (
                        source_id,
                        domain,
                        session_id,
                        immutable_sha256,
                        int(occurred_at_ms),
                        int(source_sequence),
                        disp_json,
                        int(available_at_ms),
                        now_s,
                        message_id,
                    ),
                )
                return 'queued'
            if row['immutable_sha256'] != immutable_sha256:
                raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
            return 'duplicate'

    def record_im_file_barrier(
        self,
        *,
        source_id: str,
        message_id: str,
        domain: str,
        session_id: str,
        immutable_sha256: str,
        occurred_at_ms: int,
        source_sequence: int,
        required_file_ids: list[str],
        reason: str,
        dispatch_payload: dict | None = None,
        sync_key: str | None = None,
        barrier_digest: str | None = None,
        repair: dict | None = None,
    ) -> str:
        """当消息引用的附件缺失或校验失败时，写入会话严格保序队头屏障 (status='awaiting_file')。

        - 入站原子退回时 dispatch_payload=None（消息本体不入队、msg_parser 绝不执行）；
        - 同一会话任何后序消息（occurred_at_ms/source_sequence 在该屏障之后）在队列中严格等待；
        - 待上游重新上传文件并校验通过、重发本消息后，原地升级为 queued 并严格按顺序消费。
        """
        now_s = utc_now_iso()
        lock_sfx = self._driver.for_update_suffix()
        claim_id = f'im-bar:{uuid.uuid4().hex}'
        batch_hash = hashlib.sha256(message_id.encode('utf-8')).hexdigest()[:32]
        req_json = _json_dumps([str(x) for x in required_file_ids if x])
        if repair and dispatch_payload is None:
            # 入站缺件只存校验信息。消费时缺件的自动释放仍使用原本的文件编号列表。
            req_json = _json_dumps({'files': required_file_ids, 'repair': repair})
        disp_json = _json_dumps(dispatch_payload) if dispatch_payload is not None else None
        err_msg = str(reason or 'ATTACHMENT_FILE_VERIFY_FAILED')[:250]
        m_ins_sql = self._driver.upsert_sql(
            'hx_qidian_messages',
            [
                'message_id', 'source_id', 'batch_id', 'domain', 'session_id',
                'immutable_sha256', 'occurred_at_ms', 'source_sequence', 'dispatch_json',
                'status', 'attempts', 'available_at_ms', 'lease_id', 'last_error', 'required_files_json',
                'created_at', 'updated_at',
            ],
            ['message_id'],
            [],
        )
        with self._driver.transaction(write=True) as cur:
            # P0-B2: 先无更新列占位，再 FOR UPDATE 锁行校验，绝不对已 queued/processed 行降级为 awaiting_file
            cur.execute(
                m_ins_sql,
                (
                    message_id,
                    source_id,
                    batch_hash,
                    domain,
                    session_id,
                    immutable_sha256,
                    int(occurred_at_ms),
                    int(source_sequence),
                    disp_json,
                    'im_barrier_init',
                    0,
                    0,
                    claim_id,
                    err_msg,
                    req_json,
                    now_s,
                    now_s,
                ),
            )
            cur.execute(
                f'SELECT batch_id, immutable_sha256, status, lease_id FROM hx_qidian_messages WHERE message_id=?{lock_sfx}',
                (message_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise StorageConflictError('INGRESS_RECHECK')
            if row['status'] == 'im_barrier_init' and row.get('lease_id') == claim_id:
                self._check_ingress_alias(cur, message_id, sync_key)
                cur.execute(
                    "UPDATE hx_qidian_messages SET status='awaiting_file', lease_id=NULL "
                    "WHERE message_id=? AND status='im_barrier_init' AND lease_id=?",
                    (message_id, claim_id),
                )
                return 'awaiting_file'
            if row['batch_id'] == 'legacy-sync' or row['status'] in ('im_init', 'im_barrier_init', 'qd_init'):
                raise StorageConflictError('INGRESS_RECHECK')
            if row['status'] != 'awaiting_file':
                if row['immutable_sha256'] != immutable_sha256:
                    raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                return 'duplicate'
            if sync_key and row['immutable_sha256'] != barrier_digest:
                raise StorageConflictError('INGRESS_RECHECK')
            self._check_ingress_alias(cur, message_id, sync_key)
            cur.execute(
                "UPDATE hx_qidian_messages SET source_id=?, domain=?, session_id=?, immutable_sha256=?, "
                "occurred_at_ms=?, source_sequence=?, dispatch_json=?, status='awaiting_file', "
                "lease_id=NULL, last_error=?, required_files_json=?, updated_at=? "
                "WHERE message_id=? AND status='awaiting_file'",
                (
                    source_id,
                    domain,
                    session_id,
                    immutable_sha256,
                    int(occurred_at_ms),
                    int(source_sequence),
                    disp_json,
                    err_msg,
                    req_json,
                    now_s,
                    message_id,
                ),
            )
            return 'awaiting_file'

    def transition_claimed_to_awaiting_file(
        self,
        claim: dict,
        *,
        required_file_ids: list[str],
        reason: str,
    ) -> None:
        """异步消费阶段若发现磁盘附件被截断或校验失败，将已入队消息退回 awaiting_file 屏障态并阻塞同会话后续消息。"""
        now_s = utc_now_iso()
        req_json = _json_dumps([str(x) for x in required_file_ids if x])
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                "UPDATE hx_qidian_messages SET status='awaiting_file', lease_id=NULL, "
                "last_error=?, required_files_json=?, updated_at=? WHERE message_id=? "
                "AND status='queued' AND lease_id=?",
                (str(reason or 'ATTACHMENT_FILE_VERIFY_FAILED')[:250], req_json, now_s, claim['message_id'],
                 claim['lease_id']),
            )

    def release_im_messages_awaiting_file(self, file_id: str, verify_fn) -> int:
        """文件补传并校验通过后，自动释放已持有完整 dispatch_json 且所有依赖文件均已就绪的 awaiting_file 消息。"""
        if not file_id:
            return 0
        now_s = utc_now_iso()
        now_ms = epoch_ms_now()
        # P0-10: 严禁在 DB 写事务内调用磁盘 verify_fn（锁顺序反转/长事务）。
        # 分为：1) 短只读查询候选集 -> 2) 事务外磁盘校验 -> 3) 短写事务 CAS 更新。
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                "SELECT message_id, required_files_json FROM hx_qidian_messages "
                "WHERE status='awaiting_file' AND dispatch_json IS NOT NULL "
                "ORDER BY occurred_at_ms ASC LIMIT 200",
            )
            rows = cur.fetchall()
        ready_mids: list[str] = []
        for r in rows:
            req_ids = _json_loads(r.get('required_files_json'), [])
            if not isinstance(req_ids, list) or file_id not in req_ids:
                continue
            if all(bool((verify_fn(fid) or {}).get('ok')) for fid in req_ids):
                ready_mids.append(r['message_id'])
        if not ready_mids:
            return 0
        released = 0
        with self._driver.transaction(write=True) as cur:
            for mid_r in ready_mids:
                cur.execute(
                    "UPDATE hx_qidian_messages SET status='queued', available_at_ms=?, "
                    "lease_id=NULL, last_error=NULL, required_files_json=NULL, updated_at=? "
                    "WHERE message_id=? AND status='awaiting_file'",
                    (now_ms, now_s, mid_r),
                )
                if cur.rowcount:
                    released += int(cur.rowcount)
        return released

    def record_file(self, meta: dict) -> bool:
        """登记转存文件元数据。已存在（同 sha256）返回 False，保留首次登记的文件名。"""
        now_s = utc_now_iso()
        with self._driver.transaction(write=True) as cur:
            cur.execute('SELECT file_id FROM hx_files WHERE file_id=?', (meta['file_id'],))
            if cur.fetchone() is not None:
                return False
            sql = self._driver.upsert_sql(
                'hx_files',
                ['file_id', 'sha256', 'size_bytes', 'mime', 'file_type', 'file_name', 'storage_path', 'self_id', 'message_id', 'created_at', 'updated_at'],
                ['file_id'],
                ['updated_at'],
            )
            cur.execute(
                sql,
                (
                    meta['file_id'], meta['sha256'], int(meta.get('size') or 0), str(meta.get('mime') or '')[:128],
                    str(meta.get('type') or 'file')[:16], str(meta.get('name') or '')[:255], str(meta.get('storage_path') or '')[:512],
                    str(meta.get('self_id') or '')[:128], str(meta.get('message_id') or '')[:191], now_s, now_s,
                ),
            )
        return True

    def delete_file(self, file_id: str) -> bool:
        """原子退回/清除损坏文件时同步移除 hx_files 元数据记录。"""
        with self._driver.transaction(write=True) as cur:
            cur.execute('DELETE FROM hx_files WHERE file_id=?', (file_id,))
            return bool(cur.rowcount)

    def get_file(self, file_id: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT * FROM hx_files WHERE file_id=?', (file_id,))
            row = cur.fetchone()
        return dict(row) if row else None

    @staticmethod
    def _exclude_sessions(keys: tuple[str, ...]) -> tuple[str, list[str]]:
        excluded = []
        params = []
        for key in keys:
            domain, sep, sid = key.partition('::')
            if sep:
                excluded.append('AND NOT (q.domain=? AND q.session_id=?)')
                params.extend((domain, sid))
        return ' '.join(excluded), params

    def lookup_im_domain(self, session_id: str, order: tuple[int, int], reply_id: str | None = None) -> str | None:
        """被引消息按本会话内的完整标识查找，无引用时只用未消费消息补充会话路由。"""
        with self._driver.transaction(write=False) as cur:
            if reply_id:
                cur.execute(
                    "SELECT q.domain FROM hx_qidian_messages q WHERE q.message_id=? AND q.session_id=? "
                    "AND (q.status IN ('queued','awaiting_file') OR (q.status='processed' AND EXISTS ("
                    "SELECT 1 FROM hx_sessions s JOIN hx_messages m ON m.domain=s.domain "
                    "AND m.session_id=s.session_id AND m.session_epoch=s.session_epoch "
                    "WHERE s.domain=q.domain AND s.session_id=q.session_id AND m.message_id=q.message_id)))",
                    (reply_id, session_id),
                )
                row = cur.fetchone()
                if row:
                    return row['domain']
            cur.execute(
                "SELECT domain FROM hx_qidian_messages WHERE session_id=? AND domain IN ('spot_bond','money_market') "
                "AND status IN ('queued','awaiting_file') AND (occurred_at_ms,source_sequence)<(?,?) "
                "ORDER BY occurred_at_ms DESC, source_sequence DESC, created_at DESC, message_id DESC LIMIT 1",
                (session_id, *order),
            )
            return (cur.fetchone() or {}).get('domain')

    def claim_next_queued_qidian_message(
        self,
        *,
        exclude_session_keys: tuple[str, ...] = (),
        lease_ms: int = 120000,
    ) -> dict | None:
        """从异步队列认领一条待解析消息：跨会话并行，同会话严格按 (occurred_at_ms, source_sequence) 队头串行！"""
        now_ms = epoch_ms_now()
        lock_sfx = self._driver.for_update_skip_locked_suffix()
        excluded, params = self._exclude_sessions(exclude_session_keys)
        with self._driver.transaction(write=True) as cur:
            # 先筛选真正可领取的会话队头，再取一条。后续消息数量不应影响别的会话。
            cur.execute(
                "SELECT q.* FROM hx_qidian_messages q WHERE q.status='queued' AND q.available_at_ms<=? "
                "AND NOT EXISTS (SELECT 1 FROM hx_qidian_messages p "
                "WHERE p.domain=q.domain AND p.session_id=q.session_id AND p.message_id<>q.message_id "
                "AND p.status IN ('queued','awaiting_file') AND ("
                "(p.lease_id IS NOT NULL AND p.available_at_ms>?) OR "
                "(p.occurred_at_ms, p.source_sequence, p.created_at, p.message_id) < "
                "(q.occurred_at_ms, q.source_sequence, q.created_at, q.message_id))) "
                f"{excluded} ORDER BY q.occurred_at_ms, q.source_sequence, q.created_at, q.message_id LIMIT 1{lock_sfx}",
                (now_ms, now_ms, *params),
            )
            chosen = cur.fetchone()
            if chosen is None:
                return None
            lease = uuid.uuid4().hex
            cur.execute(
                'UPDATE hx_qidian_messages SET lease_id=?, attempts=attempts+1, available_at_ms=?, updated_at=? '
                'WHERE message_id=?',
                (lease, epoch_ms_now() + max(5000, int(lease_ms)), utc_now_iso(), chosen['message_id']),
            )
            cur.execute('SELECT session_epoch, total_turns FROM hx_sessions WHERE domain=? AND session_id=?',
                        (chosen['domain'], chosen['session_id']))
            head = cur.fetchone() or {}
            return {
                'message_id': chosen['message_id'],
                'source_id': chosen['source_id'],
                'batch_id': chosen['batch_id'],
                'domain': chosen['domain'],
                'session_id': chosen['session_id'],
                'lease_id': lease,
                'session_head': (head.get('session_epoch') or '', int(head.get('total_turns') or 0)),
                'attempts': int(chosen['attempts'] or 0) + 1,
                'dispatch_payload': self._rehydrate_queued_images(cur, chosen, _json_loads(chosen['dispatch_json'], {})),
            }

    def renew_queued_qidian_message(self, claim: dict, *, lease_ms: int) -> bool:
        """只给仍在队列中且持有同一租约的任务续期，不增加尝试次数。"""
        with self._driver.transaction(write=True) as cur:
            # 等待行锁的时间可能跨过截止时间。取得锁后重新取时，且不能接管新持有者。
            cur.execute(
                "SELECT available_at_ms FROM hx_qidian_messages WHERE message_id=? AND source_id=? AND batch_id=? "
                "AND status='queued' AND lease_id=?" + self._driver.for_update_suffix(),
                (claim['message_id'], claim['source_id'], claim['batch_id'], claim['lease_id']),
            )
            owned = cur.fetchone()
            now = epoch_ms_now()
            if not owned or owned['available_at_ms'] <= now:
                return False
            cur.execute(
                "UPDATE hx_qidian_messages SET available_at_ms=?, updated_at=? "
                "WHERE message_id=? AND source_id=? AND batch_id=? AND status='queued' "
                "AND lease_id=? AND available_at_ms>?",
                (now + max(5000, int(lease_ms)), utc_now_iso(), claim['message_id'], claim['source_id'],
                 claim['batch_id'], claim['lease_id'], now),
            )
            return cur.rowcount == 1

    def finish_queued_qidian_message(
        self,
        claim: dict,
        *,
        error: str | None = None,
        max_attempts: int = 6,
        retry_base_ms: int = 1000,
        quota_pause_ms: int | None = None,
        cursor=None,
    ) -> bool:
        mid = claim['message_id']
        src = claim['source_id']
        bid = claim['batch_id']
        with (nullcontext(cursor) if cursor is not None else self._driver.transaction(write=True)) as cur:
            # 截止时间决定何时可以重领。提交时在行锁内校验实际持有者，
            # 长耗时任务若没有被接管，仍可登记成功或失败，防止整条会话无限重跑。
            cur.execute(
                "SELECT attempts, quota_attempts FROM hx_qidian_messages WHERE message_id=? AND source_id=? AND batch_id=? "
                "AND status='queued' AND lease_id=?" + self._driver.for_update_suffix(),
                (mid, src, bid, claim['lease_id']),
            )
            owned = cur.fetchone()
            if owned is None:
                return False
            now_s = utc_now_iso()
            now_ms = epoch_ms_now()
            if quota_pause_ms is not None:
                # attempts 保留领取总数，额度拒绝单独记账并保留原投递内容。
                # 额度等待按配置落库，不使用普通错误的指数退避及一分钟上限。
                if not error or quota_pause_ms <= 0:
                    raise ValueError('QUEUE_QUOTA_PAUSE_INVALID')
                cur.execute(
                    "UPDATE hx_qidian_messages SET lease_id=NULL, quota_attempts=quota_attempts+1, "
                    "last_error=?, available_at_ms=?, updated_at=? "
                    "WHERE message_id=? AND status='queued' AND lease_id=? AND attempts>quota_attempts",
                    (error[:250], now_ms + quota_pause_ms, now_s, mid, claim['lease_id']),
                )
                return cur.rowcount == 1
            ordinary_attempt = max(1, int(owned['attempts']) - int(owned['quota_attempts']))
            if error is None:
                cur.execute(
                    "UPDATE hx_qidian_messages SET status='processed', lease_id=NULL, last_error=NULL, dispatch_json=NULL, updated_at=? "
                    "WHERE message_id=?",
                    (now_s, mid),
                )
                if claim.get('domain') and claim.get('session_id'):
                    cur.execute(
                        "UPDATE hx_message_images SET image_bytes=NULL, storage='none', updated_at=? "
                        "WHERE domain=? AND session_id=? AND message_id=? AND role='body'",
                        (now_s, claim['domain'], claim['session_id'], mid),
                    )
            elif ordinary_attempt >= max_attempts:
                cur.execute(
                    "UPDATE hx_qidian_messages SET status='failed', lease_id=NULL, last_error=?, updated_at=? WHERE message_id=?",
                    (error[:250], now_s, mid),
                )
            else:
                delay_ms = min(60000, retry_base_ms * (2 ** (ordinary_attempt - 1)))
                cur.execute(
                    "UPDATE hx_qidian_messages SET status='queued', lease_id=NULL, last_error=?, available_at_ms=?, updated_at=? "
                    "WHERE message_id=?",
                    (error[:250], now_ms + delay_ms, now_s, mid),
                )
                return True

            cur.execute(
                "SELECT COUNT(*) AS rem FROM hx_qidian_messages WHERE source_id=? AND batch_id=? AND status IN ('queued','awaiting_file')",
                (src, bid),
            )
            rem = int((cur.fetchone() or {}).get('rem') or 0)
            if rem == 0:
                cur.execute(
                    "SELECT COUNT(*) AS fail_cnt FROM hx_qidian_messages WHERE source_id=? AND batch_id=? AND status='failed'",
                    (src, bid),
                )
                fail_cnt = int((cur.fetchone() or {}).get('fail_cnt') or 0)
                cur.execute(
                    'UPDATE hx_qidian_batches SET status=?, last_error=?, updated_at=? WHERE source_id=? AND batch_id=?',
                    ('partial_failed' if fail_cnt else 'processed', error[:250] if fail_cnt and error else None, now_s, src, bid),
                )
            return True

    def set_collector_source_domain(self, source_id: str, default_domain: str | None) -> dict:
        now_s = utc_now_iso()
        sql = self._driver.upsert_sql(
            'hx_collector_sources',
            ['source_id', 'default_domain', 'updated_at'],
            ['source_id'],
            ['default_domain', 'updated_at'],
        )
        with self._driver.transaction(write=True) as cur:
            cur.execute(sql, (source_id, default_domain, now_s))
        return {'source_id': source_id, 'default_domain': default_domain, 'updated_at': now_s}

    def get_collector_source_domain(self, source_id: str) -> str | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT default_domain FROM hx_collector_sources WHERE source_id=?', (source_id,))
            row = cur.fetchone()
            return (row or {}).get('default_domain') or None

    def list_collector_sources(self) -> list[dict]:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT * FROM hx_collector_sources ORDER BY updated_at DESC')
            rows = cur.fetchall()
        return [
            {
                'source_id': r['source_id'],
                'default_domain': r['default_domain'],
                'account_id': r['account_id'],
                'client_running': None if r['client_running'] is None else bool(r['client_running']),
                'logged_in': None if r['logged_in'] is None else bool(r['logged_in']),
                'online': None if r['online'] is None else bool(r['online']),
                'capture_status': r['capture_status'],
                'observed_at': r['observed_at'],
                'status': _json_loads(r['status_json'], {}),
                'updated_at': r['updated_at'],
            }
            for r in rows
        ]

