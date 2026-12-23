"""Durable batch acknowledgements and downstream result delivery in MySQL."""
import hashlib
import json
import time
import uuid
from datetime import datetime
from pathlib import Path

from runtime.feed import ContractError, integer
from runtime.obs_log import log_error, log_info, log_warn, short_id


def canonical(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), sort_keys=True, allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).digest()


TABLE_COLUMNS = {
    'hx_received_batches': 'batch_key,source_id,batch_id,payload_hash,message_count,received_at',
    'hx_receiver_status': 'source_key,source_id,batch_id,status_json,observed_at,received_at',
    'hx_result_outbox': ('delivery_id,message_id,payload_json,status,attempts,available_at,lease_id,'
                         'last_error,ack_json,created_at,delivered_at'),
}


def check_schema(store):
    started = time.monotonic()
    with store.db.cursor() as cur:
        for table, columns in TABLE_COLUMNS.items():
            cur.execute("SELECT ENGINE AS engine FROM information_schema.tables "
                        "WHERE table_schema=DATABASE() AND table_name=%s", (table,))
            engine = cur.fetchone()
            if not engine or engine['engine'] != 'InnoDB':
                log_error("DB", "mysql_transport_schema_mismatch", table=table, reason="engine_not_innodb")
                raise ContractError('MYSQL_TRANSPORT_SCHEMA_MISMATCH')
            cur.execute("SELECT COLUMN_NAME AS name FROM information_schema.statistics "
                        "WHERE table_schema=DATABASE() AND table_name=%s AND index_name='PRIMARY' "
                        "ORDER BY seq_in_index", (table,))
            if [r['name'] for r in cur.fetchall()] != [columns.split(',')[0]]:
                log_error("DB", "mysql_transport_schema_mismatch", table=table, reason="pk_mismatch")
                raise ContractError('MYSQL_TRANSPORT_SCHEMA_MISMATCH')
            cur.execute("SELECT " + columns + " FROM " + table + " LIMIT 0")
    log_info("DB", "mysql_transport_schema_verified", tables=list(TABLE_COLUMNS.keys()), elapsed_ms=(time.monotonic() - started) * 1000)


def init_schema(store):
    started = time.monotonic()
    executed = 0
    with store.db.cursor() as cur:
        ddl = Path(__file__).with_name('schema.extra.mysql.sql').read_text(encoding='utf-8')
        for stmt in ddl.split(';'):
            if stmt.strip():
                cur.execute(stmt)
                executed += 1
    log_info("DB", "mysql_transport_schema_initialized", statements=executed, elapsed_ms=(time.monotonic() - started) * 1000)
    check_schema(store)


def accept_batch(store, body):
    started = time.monotonic()
    source_id, batch_id = body['source_id'], body['batch_id']
    identity = digest([source_id, batch_id])
    payload_hash = digest(body)
    with store._transaction() as cur:
        from pymysql.err import IntegrityError
        try:
            cur.execute("INSERT INTO hx_received_batches "
                        "(batch_key,source_id,batch_id,payload_hash,message_count,received_at) "
                        "VALUES(%s,%s,%s,%s,%s,UTC_TIMESTAMP(6))",
                        (identity, source_id, batch_id, payload_hash, len(body['messages'])))
        except IntegrityError as exc:
            if not exc.args or exc.args[0] != 1062:
                raise
            cur.execute("SELECT payload_hash FROM hx_received_batches WHERE batch_key=%s FOR UPDATE", (identity,))
            if cur.fetchone()['payload_hash'] != payload_hash:
                log_error("DB", "batch_id_conflict", source_id=source_id, batch_id=batch_id)
                raise ContractError('BATCH_ID_CONFLICT')
            log_info(
                "DB",
                "batch_duplicate_replayed",
                source_id=source_id,
                batch_id=batch_id,
                messages=len(body['messages']),
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
            return
        inserted = store._ingest(cur, body['messages'])
        observed = datetime.fromisoformat(body['status']['observed_at'].replace('Z', '+00:00')).replace(tzinfo=None)
        cur.execute("INSERT INTO hx_receiver_status (source_key,source_id,batch_id,status_json,observed_at,received_at) "
                    "VALUES(%s,%s,%s,%s,%s,UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE "
                    "batch_id=IF(VALUES(observed_at)>=observed_at,VALUES(batch_id),batch_id),"
                    "status_json=IF(VALUES(observed_at)>=observed_at,VALUES(status_json),status_json),"
                    "received_at=IF(VALUES(observed_at)>=observed_at,VALUES(received_at),received_at),"
                    "observed_at=GREATEST(observed_at,VALUES(observed_at))",
                    (digest(source_id), source_id, batch_id, canonical(body['status']), observed))
    log_info(
        "DB",
        "batch_persisted",
        source_id=source_id,
        batch_id=batch_id,
        total_messages=len(body['messages']),
        newly_inserted=inserted,
        capture_status=body['status'].get('capture_status'),
        elapsed_ms=(time.monotonic() - started) * 1000,
    )


def enqueue_result(cur, message, public, run_id):
    delivery_id = digest(['huaxia.results.v1', message['source_account_id'],
                          message['conversation_id'], message['message_id']]).hex()
    payload = {'protocol': 'huaxia.results.v1', 'delivery_id': delivery_id,
               'message_id': message['message_id'], 'result': public}
    cur.execute("INSERT INTO hx_result_outbox (delivery_id,message_id,payload_json,status,available_at,created_at) "
                "VALUES(%s,%s,%s,'pending',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))",
                (delivery_id, message['message_id'], canonical(payload)))
    return delivery_id


def claim_delivery(store, lease_seconds, exclude_scopes=()):
    """同账号、同一私聊的待发结果按发生顺序投递，跨日修订也不能越过较早待发项。"""
    excluded = tuple(s for s in (exclude_scopes or ()) if s)
    with store._transaction() as cur:
        sql = (
            "SELECT o.delivery_id,o.payload_json,o.attempts,m.scope_key "
            "FROM hx_result_outbox o "
            "LEFT JOIN hx_messages m ON m.message_key=UNHEX(SHA2(o.message_id,256)) "
            "WHERE o.status='pending' AND o.available_at<=UTC_TIMESTAMP(6) "
            "AND (m.scope_key IS NULL OR NOT EXISTS ("
            "SELECT 1 FROM hx_result_outbox o2 "
            "JOIN hx_messages m2 ON m2.message_key=UNHEX(SHA2(o2.message_id,256)) "
            "WHERE o2.status='pending' AND (m2.scope_key=m.scope_key OR ("
            "JSON_EXTRACT(m2.raw_json,'$.source_account_id')=JSON_EXTRACT(m.raw_json,'$.source_account_id') "
            "AND JSON_EXTRACT(m2.raw_json,'$.conversation_id')=JSON_EXTRACT(m.raw_json,'$.conversation_id'))) "
            "AND (m2.occurred_at,m2.source_sequence,m2.received_at,m2.message_key)"
            "<(m.occurred_at,m.source_sequence,m.received_at,m.message_key)"
            ")) "
        )
        args = []
        if excluded:
            placeholders = ",".join(["%s"] * len(excluded))
            sql += f"AND (m.scope_key IS NULL OR m.scope_key NOT IN ({placeholders})) "
            args.extend(excluded)
        cur.execute(sql + "ORDER BY o.available_at,o.delivery_id LIMIT 1 FOR UPDATE", tuple(args))
        row = cur.fetchone()
        if row:
            row['lease_id'] = uuid.uuid4().hex
            row['attempts'] = int(row.get('attempts') or 0) + 1
            cur.execute("UPDATE hx_result_outbox SET lease_id=%s,attempts=attempts+1,"
                        "available_at=TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP(6)) WHERE delivery_id=%s",
                        (row['lease_id'], lease_seconds, row['delivery_id']))
            log_info(
                "DB",
                "outbox_claimed",
                delivery_id=short_id(row['delivery_id'], 16),
                scope=short_id(row.get('scope_key')),
                attempt=row['attempts'],
                lease=short_id(row['lease_id'], 8),
                lease_s=lease_seconds,
            )
        return row


def release_delivery(store, row):
    with store._transaction() as cur:
        cur.execute("UPDATE hx_result_outbox SET lease_id=NULL,attempts=IF(attempts>0,attempts-1,0),"
                    "available_at=TIMESTAMPADD(SECOND,1,UTC_TIMESTAMP(6)) "
                    "WHERE delivery_id=%s AND lease_id=%s AND status='pending'",
                    (row['delivery_id'], row['lease_id']))


def finish_delivery(store, row, error=None):
    max_attempts = integer('OUTBOX_MAX_ATTEMPTS', 16, 1, 1000)
    with store._transaction() as cur:
        if error is None:
            ack = canonical({'delivery_id': row['delivery_id'], 'accepted': True})
            cur.execute("UPDATE hx_result_outbox SET status='delivered',lease_id=NULL,last_error=NULL,"
                        "delivered_at=UTC_TIMESTAMP(6),ack_json=%s WHERE delivery_id=%s AND lease_id=%s",
                        (ack, row['delivery_id'], row['lease_id']))
            log_info(
                "DB",
                "outbox_marked_delivered",
                delivery_id=short_id(row['delivery_id'], 16),
                scope=short_id(row.get('scope_key')),
                attempts=row.get('attempts'),
            )
        elif int(row.get('attempts') or 0) >= max_attempts:
            cur.execute("UPDATE hx_result_outbox SET status='dead_letter',lease_id=NULL,last_error=%s "
                        "WHERE delivery_id=%s AND lease_id=%s",
                        (error, row['delivery_id'], row['lease_id']))
            log_error(
                "DB",
                "outbox_dead_lettered",
                delivery_id=short_id(row['delivery_id'], 16),
                scope=short_id(row.get('scope_key')),
                attempts=row.get('attempts'),
                error=error,
            )
        else:
            delay = min(3600, 5 * 2 ** min(int(row.get('attempts') or 0), 10))
            cur.execute("UPDATE hx_result_outbox SET lease_id=NULL,last_error=%s,"
                        "available_at=TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP(6)) "
                        "WHERE delivery_id=%s AND lease_id=%s",
                        (error, delay, row['delivery_id'], row['lease_id']))
            log_warn(
                "DB",
                "outbox_retry_scheduled",
                delivery_id=short_id(row['delivery_id'], 16),
                scope=short_id(row.get('scope_key')),
                attempts=row.get('attempts'),
                error=error,
                backoff_s=delay,
            )
