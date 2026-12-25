"""统一持久化仓储：下游事务级 HTTP Outbox 与 Kafka MQ Outbox 投递表。"""
from __future__ import annotations

from contextlib import nullcontext
from datetime import datetime, timezone
import hashlib
import uuid

from .errors import StorageConflictError, _json_dumps, _json_loads, epoch_ms_now, utc_now_iso


class OutboxRepositoryMixin:
    """下游 HTTP Outbox 与 Kafka MQ Outbox 投递管理 Mixin。"""

    # ------------------------------------------------------------------
    # 5. 下游事务级 Outbox 持久化、退避重试、会话队头保序与死信重推
    # ------------------------------------------------------------------
    def _format_outbox_row(self, r: dict) -> dict:
        target = r['target_url'] or '(未配置外部URL，已生成标准报文记入数据库 Outbox 审计表)'
        return {
            'delivery_id': r['delivery_id'],
            'route': r['route'],
            'route_cn': r['route_cn'] or r['route'],
            'domain': r['domain'],
            'session_id': r['session_id'],
            'session_epoch': r['session_epoch'] or '',
            'turn_no': int(r['turn_no'] or 0),
            'message_id': r['message_id'],
            'target_url': target,
            'status': r['status'],
            'http_status': r['http_status'],
            'attempts': int(r['attempts'] or 0),
            'max_attempts': int(r['max_attempts'] or 8),
            'error': r['last_error'],
            'elapsed_ms': float(r['elapsed_ms'] or 0.0),
            'pushed_at': r['pushed_at'],
            'delivered_at': r['delivered_at'],
            'payload': _json_loads(r['payload_json'], {}),
            'ack': _json_loads(r['ack_json'], None),
        }

    def save_outbox_record(self, rec: dict, *, next_retry_at_ms: int = 0, max_attempts: int = 8) -> bool:
        now_s = utc_now_iso()
        raw_url = rec.get('raw_target_url') if 'raw_target_url' in rec else rec.get('target_url') or ''
        if raw_url.startswith('(未配置'):
            raw_url = ''
        delivered_at = now_s if rec.get('status') == 'delivered' else None
        sql = self._driver.upsert_sql(
            'hx_downstream_outbox',
            [
                'delivery_id', 'route', 'route_cn', 'domain', 'session_id', 'session_epoch',
                'turn_no', 'message_id', 'target_url', 'payload_json', 'status', 'http_status',
                'attempts', 'max_attempts', 'next_retry_at_ms', 'lease_id', 'last_error',
                'ack_json', 'elapsed_ms', 'pushed_at', 'delivered_at', 'created_at', 'updated_at',
            ],
            ['delivery_id'],
            [
                'target_url', 'status', 'http_status', 'attempts', 'max_attempts',
                'next_retry_at_ms', 'lease_id', 'last_error', 'ack_json',
                'elapsed_ms', 'pushed_at', 'delivered_at', 'updated_at',
            ],
        )
        with self._driver.transaction(write=True) as cur:
            if rec.get('lease_id'):
                cur.execute(
                    "SELECT delivery_id FROM hx_downstream_outbox WHERE delivery_id=? AND lease_id=? "
                    "AND status IN ('pending','retry_pending')" + self._driver.for_update_suffix(),
                    (rec['delivery_id'], rec['lease_id']),
                )
                if cur.fetchone() is None:
                    return False
            cur.execute(
                sql,
                (
                    rec['delivery_id'],
                    rec['route'],
                    rec.get('route_cn') or rec['route'],
                    rec['domain'],
                    rec['session_id'],
                    rec.get('session_epoch') or '',
                    int(rec.get('turn_no') or 0),
                    rec['message_id'],
                    raw_url,
                    _json_dumps(rec['payload']),
                    rec['status'],
                    rec.get('http_status'),
                    int(rec.get('attempts') or 0),
                    int(max_attempts),
                    int(next_retry_at_ms),
                    None,
                    (str(rec['error'])[:250] if rec.get('error') else None),
                    _json_dumps(rec['ack']) if rec.get('ack') is not None else None,
                    float(rec.get('elapsed_ms') or 0.0),
                    rec.get('pushed_at') or now_s,
                    delivered_at,
                    now_s,
                    now_s,
                ),
            )
            return True

    def claim_due_outbox_delivery(
        self,
        *,
        exclude_session_keys: tuple[str, ...] = (),
        lease_ms: int = 30000,
        delivery_id: str | None = None,
    ) -> dict | None:
        """前台首投与后台重试共用同一租约，先排除受阻会话，再领取到期记录。"""
        now_ms = epoch_ms_now()
        lock_sfx = self._driver.for_update_skip_locked_suffix()
        excluded, params = self._exclude_sessions(exclude_session_keys)
        if delivery_id is not None:
            excluded += ' AND q.delivery_id=?'
            params.append(delivery_id)
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                "SELECT q.* FROM hx_downstream_outbox q WHERE q.status IN ('pending', 'retry_pending') "
                "AND q.next_retry_at_ms<=? AND NOT EXISTS (SELECT 1 FROM hx_downstream_outbox p "
                "WHERE p.domain=q.domain AND p.session_id=q.session_id AND p.session_epoch=q.session_epoch "
                "AND p.status IN ('pending', 'retry_pending') AND p.turn_no<q.turn_no) "
                f"{excluded} ORDER BY q.next_retry_at_ms, q.turn_no, q.delivery_id LIMIT 1{lock_sfx}",
                (now_ms, *params),
            )
            chosen = cur.fetchone()
            if chosen is None:
                return None
            lease = uuid.uuid4().hex
            cur.execute(
                'UPDATE hx_downstream_outbox SET lease_id=?, next_retry_at_ms=?, updated_at=? WHERE delivery_id=?',
                (lease, now_ms + max(5000, int(lease_ms)), utc_now_iso(), chosen['delivery_id']),
            )
            out = self._format_outbox_row(chosen)
            out['raw_target_url'] = chosen['target_url'] or ''
            out['lease_id'] = lease
            return out

    def get_outbox_delivery(self, delivery_id: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT * FROM hx_downstream_outbox WHERE delivery_id=?', (delivery_id,))
            row = cur.fetchone()
            if row is None:
                return None
            out = self._format_outbox_row(row)
            out['raw_target_url'] = row['target_url'] or ''
            return out

    def mark_outbox_for_manual_retry(
        self, delivery_id: str, *, override_url: str | None = None, lease_ms: int = 30000,
    ) -> dict | None:
        now_ms = epoch_ms_now()
        lease = uuid.uuid4().hex
        with self._driver.transaction(write=True) as cur:
            cur.execute('SELECT * FROM hx_downstream_outbox WHERE delivery_id=?' + self._driver.for_update_suffix(),
                        (delivery_id,))
            row = cur.fetchone()
            if row is None:
                return None
            if row['status'] == 'delivered':
                raise StorageConflictError('DELIVERY_ALREADY_DELIVERED')
            if row['lease_id'] and row['next_retry_at_ms'] > now_ms:
                return None
            new_url = override_url if override_url is not None else (row['target_url'] or '')
            cur.execute(
                "UPDATE hx_downstream_outbox SET status='retry_pending', target_url=?, next_retry_at_ms=?, "
                "lease_id=?, updated_at=? WHERE delivery_id=? AND status!='delivered'",
                (new_url, now_ms + max(5000, int(lease_ms)), lease, utc_now_iso(), delivery_id),
            )
            if cur.rowcount != 1:
                return None
            out = self._format_outbox_row(row)
            out.update(status='retry_pending', raw_target_url=new_url, lease_id=lease)
            return out

    def list_outbox_deliveries(
        self,
        *,
        route: str | None = None,
        session_id: str | None = None,
        domain: str | None = None,
        status: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict]:
        clauses: list[str] = []
        args: list = []
        if route:
            clauses.append('route=?')
            args.append(route)
        if session_id:
            clauses.append('session_id=?')
            args.append(session_id)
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
                f'SELECT * FROM hx_downstream_outbox{where_sql} ORDER BY updated_at DESC, turn_no DESC LIMIT ? OFFSET ?',
                tuple([*args, lim, off]),
            )
            rows = cur.fetchall()
        return [self._format_outbox_row(r) for r in rows]

    def outbox_counts_snapshot(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        total = 0
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT route, status, COUNT(*) AS cnt FROM hx_downstream_outbox GROUP BY route, status')
            for r in cur.fetchall():
                c = int(r['cnt'] or 0)
                counts[f"{r['route']}:{r['status']}"] = c
                total += c
        counts['total'] = total
        return counts

    # ------------------------------------------------------------------
    # 5b. 零篡改 MQ 消息队列与暂存 Outbox 表 (hx_mq_outbox：payload_json 与 payload_sha256 永不二次覆写)
    # ------------------------------------------------------------------
    @staticmethod
    def _format_mq_outbox_row(row: dict) -> dict:
        mq_id = str(row.get('mq_message_id') or row.get('event_id') or '')
        ev_id = str(row.get('event_id') or mq_id)
        payload_json = str(row.get('payload_json') or '{}')
        payload_obj = _json_loads(payload_json, {})
        payload_sha = str(row.get('payload_sha256') or '') or hashlib.sha256(payload_json.encode('utf-8')).hexdigest()
        st_col = int(row.get('send_time_ms') or 0)
        if st_col <= 0 and isinstance(payload_obj, dict):
            raw_st = payload_obj.get('sendTime')
            if isinstance(raw_st, (int, float)) and not isinstance(raw_st, bool) and raw_st > 0:
                st_col = int(raw_st)
            elif isinstance(raw_st, str) and raw_st.strip():
                s_st = raw_st.strip()
                if s_st.isdigit():
                    st_col = int(s_st)
                else:
                    try:
                        st_col = int(datetime.fromisoformat(s_st.replace('Z', '+00:00')).timestamp() * 1000)
                    except ValueError:
                        pass
        fast_val = row.get('fast_path')
        return {
            'mq_message_id': mq_id,
            'event_id': ev_id,
            'topic': row['topic'],
            'route': row.get('route') or '',
            'parser_service': row.get('parser_service') or '',
            'domain': row['domain'],
            'session_id': row['session_id'],
            'session_epoch': row.get('session_epoch') or '',
            'turn_no': int(row.get('turn_no') or 0),
            'message_id': row['message_id'],
            'partition_key': row.get('partition_key') or '',
            'send_time_ms': st_col,
            'kafka_partition': int(row['kafka_partition']) if row.get('kafka_partition') is not None else None,
            'kafka_offset': int(row['kafka_offset']) if row.get('kafka_offset') is not None else None,
            'fast_path': True if fast_val is None else bool(int(fast_val) if isinstance(fast_val, (int, str)) and str(fast_val).isdigit() else fast_val),
            'has_deal': bool(int(row['has_deal']) if isinstance(row.get('has_deal'), str) and str(row['has_deal']).isdigit() else row.get('has_deal')),
            'has_risk_conflict': bool(int(row['has_risk_conflict']) if isinstance(row.get('has_risk_conflict'), str) and str(row['has_risk_conflict']).isdigit() else row.get('has_risk_conflict')),
            'payload_json': payload_json,
            'payload_sha256': payload_sha,
            'payload': payload_obj,
            'status': row['status'],
            'attempts': int(row.get('attempts') or 0),
            'max_attempts': int(row.get('max_attempts') or 8),
            'next_retry_at_ms': int(row.get('next_retry_at_ms') or 0),
            'last_error': row.get('last_error'),
            'created_at': row['created_at'],
            'published_at': row.get('published_at'),
            'updated_at': row['updated_at'],
            'lease_until_ms': int(row.get('lease_until_ms') or 0),
        }

    @staticmethod
    def _mq_outbox_param_tuple(rec: dict) -> tuple[list[str], tuple]:
        now_s = utc_now_iso()
        mq_id = str(rec.get('mq_message_id') or rec.get('event_id') or '').strip()[:96]
        if not mq_id:
            raise ValueError('MQ_MESSAGE_ID_OR_EVENT_ID_REQUIRED')
        ev_id = str(rec.get('event_id') or mq_id).strip()[:96]
        if 'payload_json' in rec and rec['payload_json'] is not None:
            raw_payload_json = str(rec['payload_json'])
        else:
            raw_payload_json = _json_dumps(rec.get('payload') or {})
        payload_sha = str(rec.get('payload_sha256') or '').strip() or hashlib.sha256(raw_payload_json.encode('utf-8')).hexdigest()
        cols = [
            'mq_message_id', 'event_id', 'topic', 'route', 'parser_service', 'domain',
            'session_id', 'session_epoch', 'turn_no', 'message_id', 'partition_key',
            'send_time_ms', 'kafka_partition', 'kafka_offset',
            'fast_path', 'has_deal', 'has_risk_conflict',
            'payload_json', 'payload_sha256', 'status', 'attempts', 'max_attempts',
            'next_retry_at_ms', 'last_error', 'created_at', 'published_at', 'updated_at',
            'lease_until_ms', 'claim_token',
        ]
        claim_tok = str(rec.get('claim_token') or '').strip()[:64] or None
        params = (
            mq_id,
            ev_id,
            str(rec.get('topic') or '')[:128],
            str(rec.get('route') or '')[:32],
            str(rec.get('parser_service') or '')[:32],
            str(rec.get('domain') or '')[:32],
            str(rec.get('session_id') or '')[:180],
            str(rec.get('session_epoch') or '')[:32],
            int(rec.get('turn_no') or 0),
            str(rec.get('message_id') or '')[:191],
            str(rec.get('partition_key') or '')[:191],
            int(rec.get('send_time_ms') or 0),
            rec.get('kafka_partition'),
            rec.get('kafka_offset'),
            1 if rec.get('fast_path', True) else 0,
            1 if rec.get('has_deal') else 0,
            1 if rec.get('has_risk_conflict') else 0,
            raw_payload_json,
            payload_sha[:64],
            str(rec.get('status') or 'staged')[:32],
            int(rec.get('attempts') or 0),
            int(rec.get('max_attempts') or 8),
            int(rec.get('next_retry_at_ms') or 0),
            (str(rec['last_error'])[:250] if rec.get('last_error') else None),
            str(rec.get('created_at') or now_s),
            rec.get('published_at'),
            str(rec.get('updated_at') or now_s),
            int(rec.get('lease_until_ms') or 0) if claim_tok else 0,
            claim_tok,
        )
        return cols, params

    def save_mq_outbox_record(self, rec: dict) -> None:
        """首次持久化 MQ 消息：同时支持 mq_message_id 与 event_id，若主键已存在仅更新投递状态元数据，严禁覆写 payload_json 与 payload_sha256。"""
        cols, params = self._mq_outbox_param_tuple(rec)
        sql = self._driver.upsert_sql(
            'hx_mq_outbox',
            cols,
            ['mq_message_id'],
            [
                'kafka_partition', 'kafka_offset', 'status', 'attempts', 'max_attempts',
                'next_retry_at_ms', 'last_error', 'published_at', 'updated_at',
                'lease_until_ms', 'claim_token',
            ],
        )
        with self._driver.transaction(write=True) as cur:
            cur.execute(sql, params)

    def insert_mq_outbox_record_if_absent(
        self,
        rec: dict,
        *,
        cursor=None,
        _prepared: tuple[list[str], tuple] | None = None,
    ) -> bool:
        """仅当 mq_message_id 尚不存在时插入（主线程先落库 pending + 租约）；已存在返回 False 且不改动任何列。

        用普通 INSERT + 捕获主键冲突实现，不依赖驱动 rowcount 语义（PyMySQL CLIENT.FOUND_ROWS 等）。
        """
        cols, params = _prepared if _prepared is not None else self._mq_outbox_param_tuple(rec)
        sql = f"INSERT INTO hx_mq_outbox ({', '.join(cols)}) VALUES ({', '.join(['?'] * len(cols))})"
        try:
            with (nullcontext(cursor) if cursor is not None else self._driver.transaction(write=True)) as cur:
                cur.execute(sql, params)
            return True
        except Exception as exc:  # noqa: BLE001
            if type(exc).__name__ == 'IntegrityError':
                code = exc.args[0] if exc.args else None
                msg = str(exc)
                if code == 1062 or 'UNIQUE constraint failed' in msg or 'Duplicate entry' in msg:
                    return False
            raise

    def update_mq_outbox_delivery_state(self, rec: dict) -> None:
        """更新 MQ 投递状态（SQL 语句物理层面不包含 payload_json / payload_sha256 列，100% 保证零篡改）。"""
        self.finish_mq_outbox_delivery(rec, claim_token=None)

    def mark_kafka_write_started(self, mq_message_id: str, claim_token: str) -> bool:
        """在调用非事务 Kafka 之前持久化不确定区间。进程失联时由人工核账，禁止按普通过期租约重投。"""
        if not mq_message_id or not claim_token:
            return False
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                "UPDATE hx_mq_outbox SET status='outcome_unknown',last_error=?,updated_at=? "
                "WHERE mq_message_id=? AND claim_token=? AND status IN ('pending','sending') "
                "AND lease_until_ms>? AND route<>'staging'",
                ('KAFKA_ACK_PENDING', utc_now_iso(), mq_message_id, claim_token, epoch_ms_now()),
            )
            return int(cur.rowcount or 0)==1

    def finish_mq_outbox_delivery(self, rec: dict, *, claim_token: str | None) -> bool:
        """发送结束后回写状态并释放租约。给出 claim_token 时为 CAS：仅当前持有该令牌的行才更新，返回是否更新成功。"""
        now_s = rec.get('updated_at') or utc_now_iso()
        mq_id = str(rec.get('mq_message_id') or rec.get('event_id') or '')
        sql = (
            'UPDATE hx_mq_outbox SET kafka_partition=?, kafka_offset=?, status=?, attempts=?, max_attempts=?, '
            'next_retry_at_ms=?, last_error=?, published_at=?, updated_at=?, lease_until_ms=0, claim_token=NULL '
            'WHERE mq_message_id=?'
        )
        params: list = [
            rec.get('kafka_partition'),
            rec.get('kafka_offset'),
            rec['status'],
            int(rec.get('attempts') or 0),
            int(rec.get('max_attempts') or 8),
            int(rec.get('next_retry_at_ms') or 0),
            (str(rec['last_error'])[:250] if rec.get('last_error') else None),
            rec.get('published_at'),
            now_s,
            mq_id,
        ]
        if claim_token:
            sql += ' AND claim_token=?'
            params.append(str(claim_token))
        with self._driver.transaction(write=True) as cur:
            cur.execute(sql, tuple(params))
            return int(cur.rowcount or 0) >= 1

    def get_mq_outbox_record(self, mq_message_id: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT * FROM hx_mq_outbox WHERE mq_message_id=? OR event_id=? LIMIT 1', (mq_message_id, mq_message_id))
            row = cur.fetchone()
            return self._format_mq_outbox_row(row) if row else None

    def find_repo_raw_message_outbox(self, session_id: str, message_id: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                "SELECT * FROM hx_mq_outbox WHERE domain='money_market' AND route='repo_raw_message' "
                "AND session_id=? AND message_id=? "
                "ORDER BY created_at DESC LIMIT 1",
                (str(session_id), str(message_id)),
            )
            row = cur.fetchone()
            return self._format_mq_outbox_row(row) if row else None

    # ---- MQ outbox 原子领取（CAS + 租约） -------------------------------------------------
    # 状态机：pending(主线程发送中，持租约) / sending(drain 或补投领取，持租约)
    #        --发送成功--> published ；--失败--> retry_pending / dead_letter（同时清空 claim_token、lease_until_ms=0）。
    # 只有 CAS `UPDATE ... WHERE <可领取条件>` rowcount==1 的一方才允许发 Kafka；
    # pending/sending 只有在租约过期后（进程崩溃、发送卡死）才能被别人接手。
    MQ_OUTBOX_DEFAULT_LEASE_MS = 60_000

    @staticmethod
    def _mq_claim_condition(*, force: bool, allow_unknown: bool = False) -> str:
        # 存量 pending 行（迁移前写入，lease_until_ms=0）按 updated_at 早于 now-lease 视为租约过期
        lease_expired = (
            "(status IN ('pending', 'sending') AND ("
            "(lease_until_ms > 0 AND lease_until_ms <= ?) OR (lease_until_ms = 0 AND updated_at < ?)))"
        )
        if force:
            ready = (
                "status IN ('retry_pending', 'staged', 'dead_letter', 'outcome_unknown')"
                if allow_unknown
                else "status IN ('retry_pending', 'staged', 'dead_letter')"
            )
            return f"route <> 'staging' AND ({ready} OR {lease_expired})"
        ready = "(status IN ('retry_pending', 'staged') AND next_retry_at_ms <= ?)"
        return f"route <> 'staging' AND ({ready} OR {lease_expired})"

    @staticmethod
    def _mq_claim_params(now_ms: int, lease_ms: int, *, force: bool) -> tuple:
        cutoff_iso = datetime.fromtimestamp(max(0, now_ms - lease_ms) / 1000.0, tz=timezone.utc).strftime(
            '%Y-%m-%dT%H:%M:%S.%f'
        )[:-3] + 'Z'
        if force:
            return (now_ms, cutoff_iso)
        return (now_ms, now_ms, cutoff_iso)

    def _mq_lease_ms(self, lease_ms: int | None) -> int:
        try:
            val = int(lease_ms) if lease_ms is not None else self.MQ_OUTBOX_DEFAULT_LEASE_MS
        except (TypeError, ValueError):
            val = self.MQ_OUTBOX_DEFAULT_LEASE_MS
        return max(1000, val)

    def _format_claimed_mq_outbox_row(self, row: dict, token: str) -> dict:
        """投递须核验库内原值。历史查询展示用的空载荷、摘要回填不能作为投递依据。"""
        try:
            result = self._format_mq_outbox_row(row)
        except (TypeError, ValueError, OverflowError):
            # 仅隔离本行格式转换错误。领取事务、查询和状态写回错误照常上抛。
            result = {**row, '_invalid_delivery_metadata': True}
        result['payload_json'] = row.get('payload_json')
        result['payload_sha256'] = row.get('payload_sha256')
        result['claim_token'] = token
        return result

    def claim_due_mq_outbox_records(
        self,
        *,
        limit: int = 100,
        lease_ms: int | None = None,
        claim_token: str | None = None,
    ) -> list[dict]:
        """原子领取到期待投递的 MQ outbox 行：逐行 CAS 改为 `sending` 并写租约，只返回本次 rowcount==1 领到的行。

        返回的每行带 `claim_token`，发送完成后必须用 `finish_mq_outbox_delivery(rec, claim_token=...)` 回写。
        MySQL 8.0.1+ 候选查询使用 `FOR UPDATE SKIP LOCKED`，多实例并发 drain 互不阻塞。
        """
        now_ms = epoch_ms_now()
        lease = self._mq_lease_ms(lease_ms)
        lim = max(1, min(int(limit), 500))
        token = str(claim_token or uuid.uuid4().hex)[:64]
        now_s = utc_now_iso()
        cond = self._mq_claim_condition(force=False)
        cond_params = self._mq_claim_params(now_ms, lease, force=False)
        lock_sfx = self._driver.for_update_skip_locked_suffix() if hasattr(self._driver, 'for_update_skip_locked_suffix') else ''
        claimed_ids: list[str] = []
        rows_out: list[dict] = []
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                f'SELECT mq_message_id FROM hx_mq_outbox WHERE {cond} '
                f"ORDER BY send_time_ms ASC, turn_no ASC, CASE WHEN route='repo_raw_message' THEN 0 ELSE 1 END, "
                f'created_at ASC LIMIT ?{lock_sfx}',
                (*cond_params, lim),
            )
            cand_ids = [str(r['mq_message_id']) for r in cur.fetchall()]
            for mid in cand_ids:
                cur.execute(
                    f"UPDATE hx_mq_outbox SET status='sending', claim_token=?, lease_until_ms=?, updated_at=? "
                    f'WHERE mq_message_id=? AND {cond}',
                    (token, now_ms + lease, now_s, mid, *cond_params),
                )
                if int(cur.rowcount or 0) == 1:
                    claimed_ids.append(mid)
            for mid in claimed_ids:
                cur.execute('SELECT * FROM hx_mq_outbox WHERE mq_message_id=? AND claim_token=?', (mid, token))
                row = cur.fetchone()
                if row is not None:
                    rows_out.append(row)
        return [self._format_claimed_mq_outbox_row(row, token) for row in rows_out]

    def claim_mq_outbox_record(
        self,
        mq_message_id: str,
        *,
        lease_ms: int | None = None,
        claim_token: str | None = None,
        force: bool = True,
        allow_unknown: bool = False,
    ) -> dict | None:
        """按编号原子领取一行（手工补投 / 同一 mq_message_id 再次入队）。

        `force=True` 时 retry_pending / staged / dead_letter 不看退避时间立即可领；pending/sending 仍须租约过期。
        `outcome_unknown` 仅在显式 `allow_unknown=True`（人工确认重投）时才允许领取。
        已 published 或正被他人持有租约时返回 None（调用方不得发送）。
        """
        now_ms = epoch_ms_now()
        lease = self._mq_lease_ms(lease_ms)
        token = str(claim_token or uuid.uuid4().hex)[:64]
        cond = self._mq_claim_condition(force=force, allow_unknown=allow_unknown)
        cond_params = self._mq_claim_params(now_ms, lease, force=force)
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                'SELECT mq_message_id FROM hx_mq_outbox WHERE mq_message_id=? OR event_id=? LIMIT 1',
                (mq_message_id, mq_message_id),
            )
            hit = cur.fetchone()
            if hit is None:
                return None
            mid = str(hit['mq_message_id'])
            cur.execute(
                f"UPDATE hx_mq_outbox SET status='sending', claim_token=?, lease_until_ms=?, updated_at=? "
                f'WHERE mq_message_id=? AND {cond}',
                (token, now_ms + lease, utc_now_iso(), mid, *cond_params),
            )
            if int(cur.rowcount or 0) != 1:
                return None
            cur.execute('SELECT * FROM hx_mq_outbox WHERE mq_message_id=? AND claim_token=?', (mid, token))
            row = cur.fetchone()
        if row is None:
            return None
        return self._format_claimed_mq_outbox_row(row, token)

    def list_mq_outbox_records(
        self,
        *,
        domain: str | None = None,
        topic: str | None = None,
        route: str | None = None,
        exclude_route: str | None = None,
        session_id: str | None = None,
        status: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict]:
        clauses: list[str] = []
        args: list = []
        if domain:
            clauses.append('domain=?')
            args.append(domain)
        if topic:
            clauses.append('topic=?')
            args.append(topic)
        if route:
            clauses.append('route=?')
            args.append(route)
        if exclude_route:
            clauses.append('route<>?')
            args.append(exclude_route)
        if session_id:
            clauses.append('session_id=?')
            args.append(session_id)
        if status:
            clauses.append('status=?')
            args.append(status)
        where_sql = (' WHERE ' + ' AND '.join(clauses)) if clauses else ''
        lim = max(1, min(int(limit), 500))
        off = max(0, int(offset))
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                f'SELECT * FROM hx_mq_outbox{where_sql} ORDER BY send_time_ms ASC, turn_no ASC, created_at ASC LIMIT ? OFFSET ?',
                tuple([*args, lim, off]),
            )
            rows = cur.fetchall()
        return [self._format_mq_outbox_row(r) for r in rows]

    def mq_outbox_counts_snapshot(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        total = 0
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT topic, status, COUNT(*) AS cnt FROM hx_mq_outbox GROUP BY topic, status')
            for r in cur.fetchall():
                c = int(r['cnt'] or 0)
                counts[f"{r['topic']}:{r['status']}"] = c
                total += c
        counts['total'] = total
        return counts

